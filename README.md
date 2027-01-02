简体中文 | [English](README.en.md)

# ZeroMetrics 0.8.1 + ZeroAgent 0.8.1

[![Release v0.8.1](https://img.shields.io/badge/release-v0.8.1-2356eb.svg)](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.1)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![ZeroAgent v0.8.1](https://img.shields.io/badge/ZeroAgent-11.52%20MiB%20Rust-0f766e.svg)](docs/zeroagent.md)
[![Rust](https://img.shields.io/badge/built%20with-Rust%20%2B%20Zerolang-0f172a.svg)](docs/architecture.md)
[![PromQL](https://img.shields.io/badge/PromQL-Prometheus%203.17.0%200--ULP-059669.svg)](https://samuelsupe.github.io/zerometrics/promql.html)
[![Linux io_uring](https://img.shields.io/badge/Linux-native%20io__uring-1e3a8a.svg)](https://samuelsupe.github.io/zerometrics/deploy.html#io-uring-ops)
[![Docs](https://img.shields.io/badge/docs-samuelsupe.github.io%2Fzerometrics-2356eb.svg)](https://samuelsupe.github.io/zerometrics/)

> **[官方网站与文档](https://samuelsupe.github.io/zerometrics/)** · **[全栈对比 vs VictoriaMetrics + vmagent](docs/vs-victoriametrics.md)** · **[ZeroAgent 0.8.1 采集器手册](docs/zeroagent.md)** · **[9 页 PDF 基准报告](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)** ([English PDF](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)) · **[运维打包与部署](https://samuelsupe.github.io/zerometrics/deploy.html)** · **[工程不变量 (`AGENTS.md`)](AGENTS.md)**

ZeroMetrics 是用 **Rust** 构建的高性能多租户时序数据库（零 Go / 零 CGO），内置纯 `libc` 原生 Linux **`io_uring`** 异步 I/O、**61×2** 双架构静态验证 [zerolang](https://github.com/vercel-labs/zerolang) 原生内核与 **Prometheus 3.17.0 0-ULP 兼容**的统一 SoA 向量化 PromQL 引擎；配套轻量级纯 Rust 边缘指标采集器 **ZeroAgent 0.8.1**（11.52 MiB stripped，零 TSDB/PromQL 依赖）。单机与 Shared Nothing 分布式集群原生提供 Exemplars、内嵌零 CDN Web UI、细粒度基数限流、OIDC/JWKS 零绕过标签级 RBAC、6 云对象存储无密 Ambient IAM、在线自动扩缩容、纯 Go Kubernetes Operator、`SIGHUP`/`/-/reload` 热重载，并永久保证 **`>= v0.7.0` 磁盘无感升级兼容**。

## ZeroMetrics 0.8.1 vs VictoriaMetrics v1.159.0 裸机实测

基于未修改裸机 **`ninedb-bench`** 套件（OrbStack Linux `7.2.12-orbstack` aarch64，17 vCPU / 31.36 GiB RAM，每次冷查类别前执行进程重启与真实 `sync && echo 3 > /proc/sys/vm/drop_caches`）。自 v0.8.0 四项通用化优化（`490faf7`）使 `medium` 冷查再降 **-16.3%**、`highcard-1.14m` 冷查再降 **-15.9%**、查询峰值 RSS 锐减 **-117.4 MiB** 后，**v0.8.1** 进一步在 7 类超越 `ninedb-bench` 的高难多形态负载（W1–W7）中根除 422 误报 OOM 与单飞死锁，并将 15% 乱序迟到写入提速 **26.2×**、`stats=all` 提速最高 **46.7×**、300k 高基数查询峰值 RSS 再降 **-80.3%**。完整分项与单查询分析见 **[全栈对比手册](docs/vs-victoriametrics.md)** 与 **[9 页 PDF 基线报告](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)**。

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **静态占盘（B/样本）** | 1.9204 vs **1.725** | **2.106** vs 3.720（**-43.4%**） | **3.91** vs 6.56（**-40.4%**） |
| **冷查总耗时 Cold（ms）** | **280.60** vs 847.4（**3.02×**） | **389.3** vs 3,183.3（**8.18×**） | **428.03** vs 6,617.7（**15.46×**） |
| **无缓存热查 NoCache-Warm（ms）** | **53.36** vs 487.9（**9.14×**） | **149.7** vs 1,981.7（**13.24×**） | **231.51** vs 4,898.9（**21.16×**） |
| **默认缓存热查 Cached-Warm（ms）** | **23.39** vs 198.9（**8.50×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **查询峰值 RSS（NoCache-Warm）** | 681.1 vs **261 MiB** | 990 vs **783 MiB** | **1,028.8** vs 1,484 MiB（**-30.7%**） |
| **冷查 `syscr` 读系统调用** | **54** vs 2,232（**-97.6%**） | **134** vs 3,340（**-96.0%**） | **131** vs 3,007（**-95.6%**） |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 160 题总计：**ZM 0 真实偏差** vs **VM 54 偏差** |

## ZeroAgent 0.8.1 vs `vmagent-prod v1.159.0` 裸机实测（A1–A6 多形态负载）

同台 OrbStack Linux `aarch64` 宿主机（限定 4 线程 `TOKIO_WORKER_THREADS=4` / `GOMAXPROCS=4`、`queues=8`、`max_block_samples=10000`，详见[全栈对比手册](docs/vs-victoriametrics.md)与[ZeroAgent 手册](docs/zeroagent.md)）：

| 场景 / 指标 | `vmagent-prod v1.159.0` | `ZeroAgent 0.8.0`（`197ae34`） | `ZeroAgent 0.8.1`（`2263390`+） |
| --- | ---: | ---: | ---: |
| **Stripped 二进制体积** | 20.93 MiB | **11.52 MiB（-45%）** | **11.52 MiB（-45%）** |
| **A1a 50k@1s Raw 拉取 CPU / RSS** | 0.81s · 69.7 MiB | 0.50s · 67.5 MiB | **0.32s（2.53× 省 CPU）** · **52.8 MiB** |
| **A1b 400k@2s 拉取（RW v2 Zstd）CPU / 带宽** | 2.63s · 20.74 B/s（RW v1） | 2.04s · 1.85 B/s | **0.78s（3.37× 省 CPU）** · **1.85 B/s（11.2× 省带宽）** |
| **A2 Push RW v1→v1 吞吐 / CPU / RSS** | **39.74M s/s** · 21.2s · 35.6 MiB | 9.09M s/s · 26.5s · 24.5 MiB | **34.58M s/s（3.80×）** · **12.9s（1.64× 省 CPU）** · **29.4 MiB** |
| **A2 Push RW v2→v2 Zstd 吞吐 / CPU / RSS / p99** | — | 7.57M s/s · 27.9s · 22.8 MiB · 9.4ms | **37.90M s/s（5.01×）** · **14.2s** · **19.7 MiB** · **4.2ms** |
| **A2 Multi-Proto Push（OTLP HTTP / Influx / OpenTSDB）** | 9.15M / 11.46M / 7.14M s/s | 2.75M / 3.40M / 3.02M s/s | **11.72M（+28%） / 11.80M（+3%） / 10.94M（+53%）s/s**（RSS 低 **2.25×–2.75×**） |
| **A3 100 租户分流 吞吐 / 峰值 RSS / p99** | — | 1.95M s/s · 1,500 MiB · 319ms | **6.61M s/s（3.40×）** · **61.8 MiB（-24.3× RSS）** · **16.8ms（19×）** |
| **A6 20k Target `file_sd` 热重载 / `/targets`** | — | reload 瞬间 `active=0` · 76.3ms | **`active=2,523`（0 `STALE_NAN` 风暴）** · **14.8ms（5.14×）** |

> **客观说明**：VictoriaMetrics v1.159.0 在 `medium` 静态占盘（`1.725` vs `1.9204 B/s`）、`medium`/`500k` 查询峰值 RSS、`500k` Flush+Compact 与 `1.14m` 冷启 P50 上领先；`ZeroAgent 0.8.1` 已在拉取抓取 CPU（低 **2.5×–3.4×**）、OTLP/HTTP、InfluxDB、OpenTSDB 推送吞吐及内存/出站带宽上全面反超 `vmagent v1.159.0`，而 `vmagent` 仍在 4 线程 RW v1→v1 极限推转 RPS（`39.74M` vs `34.58M s/s`，但 ZeroAgent CPU 低 1.64×）、Graphite TCP 推转吞吐（`11.24M` vs `5.01M s/s`，ZeroAgent 内存低 3.56×）及专有云 SD 广度上领先。

## v0.8.1 核心性能突破与稳定性加固

- **TSDB 引擎深度优化（W1–W7）与并发无死锁加固（`a5e6c8d`、`29f4d87`、`2263390`、`050e27c`）**：
  - **零误报 422 OOM 与自适应波次调度**：为 `eval_fused_morsel_agg` 与 `eval_fused_morsel_topk` 增加流式波次内存退还护卫与 Wave-1 实证自适应波次尺寸，彻底消除 `256 MiB` 默认配额下 100k–500k 高基数 `sum/avg/quantile/topk`、W1 33.3h 稠密查询及 W4 全部 3 项原生直方图 60 步范围查询的 422 误报 OOM（W1–W4 查询峰值 RSS 降低 **-42.4% ~ -80.3%**）。
  - **高难负载全面提速**：W6 15% 乱序迟到写入整批吞吐飙升 **+26.2×**（`0.13 → 3.41 M/s`，CPU 降 **13.2×**，迟到子集 `0.02 → 1.65 M/s`，压实后重叠段由 `10` 合并为 `2`）；W2 `/label/pod/values?limit=100` 热查提速 **+17.0×**（`6.11 → 0.36 ms`，冷查 **2.9×**）；`stats=all` 保持列存/融合快路径，W3 `neg_ns` 提速 **+46.7×**（`406.9 → 8.7 ms`）、W2 提速 **21.5×**；W3 300k 高基数查询峰值 RSS 暴降 **-80.3%**（`1,113.4 → 219.0 MiB`，精确 `17× → 1×` 单飞去重）；并行化原生直方图、`topk`、`join`、`label_replace` 与 JSON 排序；HTTP 独立元数据与 Exemplar 并发泳道 `meta_queries`（W7 元数据 QPS **3.81×**、`label/pod/values` p50 **10.5×**）。
  - **并发安全与多核扩展**：彻底消除 `Blocks` 单飞跨波次 AB-BA 与 Rayon 工作窃取死锁（`2263390`，通过 16 线程 Rayon + 外部线程 327 页 × 10 轮 `io_uring`/`posix` 压力测试），并将冷页解压池 `Blocks::decode_pool()` 扩展至多核自适应（`>8` 核按 `(n/2).clamp(8, 32)` 弹性扩展，`050e27c`）。
- **ZeroAgent 0.8.1 全路径零分配重构与严格对等加固（A1–A6，`26556f0`、`d698e14`）**：
  - 引入扁平字节 Arena `FlatBatch`（热路径每样本 **0 次**堆分配）、零 `prost` 流式 RW v2/OTLP 解码器、经校验的 RW v1/v2 零重编透传（在 `d698e14` 中补齐微批合并 `direct_encode_threshold` 及自定义桶直方图 `schema=-53` / 未排序重复标签 / `MAX_PUSH_EXEMPLARS` 精确回退对等）、32 分片 `StreamAggregator`/`Deduplicator` 与 SplitMix64 无偏分位数蓄水池 RNG（`d698e14`）。
  - 锁外租户分流与全局未压缩内存硬顶将 100 租户峰值 RSS 压缩 **-24.3×**（`1,500 → 61.8 MiB`）；同规格多 URL 扇出共享 O(1) `Bytes` 编码 + 异步落盘（1 路 503 宕机时 0 队头阻塞）；256 KiB `ZMSPOOL1` 顺序预读 + 单次持久游标 `fsync`；热重载保留动态 SD 活跃快照，根除 20k 目标 `STALE_NAN` 风暴。
- **云原生治理、永久兼容与全量验证**：沿用并巩固 v0.8.0 引入的 Exemplars（`ZMEX0001`）、零 CDN SHA-256 CSP Web UI、逐序列隔离基数限流、OIDC/JWKS + 零绕过标签级 RBAC、6 云 OpenDAL + Ambient IAM、RF3 最小迁移在线扩缩容、纯 Go Kubernetes Operator（含 `spec.agent`）、`SIGHUP`/`/-/reload` 热重载，以及永久 **`>= v0.7.0` 磁盘无感升级兼容**（[AGENTS.md](AGENTS.md)）。v0.8.1 在 OrbStack Linux 下全线通过 **526/526** 工作区库测试（`d698e14`）、0 Clippy 告警、`upgrade_compat` 2/2、1,479 次跨种子属性压测、`blocks_singleflight_rayon_multiwave_stress`、`2,977 + 660 + 681` PromQL 3.17.0 全量兼容、13/13 崩溃故障注入与 Operator `-race` 校验。

## 快速安装与运维部署

ZeroMetrics 0.8.1 发行包内置 `zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`、`zeroagent` 与 `zmmigrate`（完整配置与 `io_uring` 调优见 [部署与打包方案](https://samuelsupe.github.io/zerometrics/deploy.html)）：

```bash
# 1. 一键脚本安装（自动校验 SHA-256；支持 --version v0.8.1 / --systemd / --from-tar / --uninstall）
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.1 --systemd

# 2. Debian / Ubuntu (.deb) 与独立 ZeroAgent 轻量包
sudo dpkg -i "zerometrics_0.8.1_$(dpkg --print-architecture).deb"
sudo dpkg -i "zeroagent_0.8.1_$(dpkg --print-architecture).deb"
sudo systemctl enable --now zerometrics zeroagent

# 3. RHEL / Rocky / Alma / Fedora (.rpm)
sudo dnf install -y "./zerometrics-0.8.1-1.$(uname -m).rpm" "./zeroagent-0.8.1-1.$(uname -m).rpm"

# 4. Docker Compose（单机 + Grafana / ZeroMetrics + ZeroAgent 端到端栈 / 3 节点 HA 集群）
docker compose -f deploy/docker/docker-compose.yml up -d
docker compose -f deploy/docker/docker-compose.agent.yml up -d
docker compose -f deploy/docker/docker-compose.cluster.yml up -d

# 5. Kubernetes Helm v3 Charts 与 Pure-Go Operator
helm upgrade --install zm deploy/helm/zerometrics --namespace monitoring --create-namespace
helm upgrade --install zeroagent deploy/helm/zeroagent --namespace monitoring --set mode=statefulset --set replicas=3

# 6. Homebrew（Linux）与本地全量打包
brew install --formula packaging/homebrew/zerometrics.rb
make pkg-all && make pkg-helm
```

## 文档导航

| 任务 | 文档与示例 |
| --- | --- |
| 全栈对比与工程验证 | [ZeroMetrics + ZeroAgent 0.8.1 vs VictoriaMetrics + vmagent v1.159.0](docs/vs-victoriametrics.md) · [9 页 PDF 报告](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf) ([English PDF](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)) · [工程不变量 (`AGENTS.md`)](AGENTS.md) |
| ZeroAgent 0.8.1 采集器 | [ZeroAgent 0.8.1 采集与运维手册](docs/zeroagent.md) · [Docker Compose 栈](deploy/docker/docker-compose.agent.yml) · [Helm Chart](deploy/helm/zeroagent/values.yaml) |
| 运维打包、Web UI、热重载与 `io_uring` | [部署与打包方案](https://samuelsupe.github.io/zerometrics/deploy.html) · [单机运维手册](docs/operations.md) · [基础配置](examples/standalone.yaml) · [本地分级](examples/tiers.yaml) |
| 多租户、OIDC/RBAC、多云 IAM 与冷热分层 | [租户与冷热分层运维](docs/tenancy.md) · [S3 / MinIO 配置](examples/object-storage.yaml) |
| 集群部署、在线自动扩缩容与 K8s Operator | [集群架构与一致性](docs/cluster-design.md) · [集群运维与 Operator](docs/cluster.md) · [故障隔离与在线变更](docs/cluster-publication.md) · [Operator 示例](deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml) |
| 数据迁移、存储兼容与查询治理 | [存储升级兼容与滚动升级](docs/upgrade.md) · [数据导入导出](docs/migration.md) · [慢查询、取消与资源治理](docs/queries.md) |
| 实现内核与构建验收 | [数据路径、Workspace 与 Zerolang](docs/architecture.md) · [构建与全量验证](docs/testing.md) · [Zerolang SIMD 评估报告 (PDF)](docs/zerolang-optimization-report.pdf) ([English PDF](docs/zerolang-optimization-report-en.pdf)) |

## 启动单机与 ZeroAgent 演练（便携 `.tar.gz` 或源码）

以下命令均在 Linux（或本地 OrbStack Linux）内执行。使用便携发行包时，下载并校验对应架构压缩包：

```bash
pkg="zerometrics-0.8.1-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1"
curl -fLsS -O "$url/$pkg.tar.gz" && curl -fLsS -O "$url/$pkg.tar.gz.sha256"
sha256sum --check "$pkg.tar.gz.sha256"
tar xzf "$pkg.tar.gz"
cd "$pkg"
sha256sum --check --quiet SHA256SUMS
bin=./zerometrics
```

从源码构建时，生产二进制仅需 Rust 1.95+、`protoc`、Make 与固定版本的 `zerolang`（零 Go / CGO 依赖；Go 仅用于 `deploy/operator`、`bench/` 与上游 Prometheus 差分测试）：

```bash
make tools
make build-all
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
bin="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"
agent="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zeroagent"
```

签发本地短期演练凭据并启动单机实例（数据目录 `run/local/node`，同步 WAL、`io_engine: auto`、内置 Web UI 监听 `http://127.0.0.1:8428/`）：

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

同时验证就绪状态、PromQL、TSDB/基数状态与 ZeroAgent 0.8.1 配置检查：

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tsdb"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" | grep -E '^zerometrics_(io_uring|zerolang)_'
"$agent" --check-config --config packaging/systemd/zeroagent.yaml
```

## 运行 Shared Nothing 集群

**0.8.1 集群沿用 v6 签名配置（`zerometrics/v6`）、ShardGroup 分段 WAL 与 CAS Blob Pool 轻量清单快照，保持 `ROUTING_VERSION = 5` 一致性哈希域稳定，并内置动态节点发现、最小迁移 RF3 在线扩缩容（`POST /api/v1/admin/cluster/scale`）与纯 Go Kubernetes Operator。** 集群只需常驻 `zm-insert`、`zm-select`、`zm-storage`，支持 `quorum`（默认）、`all`、`fast` 与 `async` 四种确认模式。

```bash
export ZM_BIN="$bin"
export ZM_PYTHON="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh
```

HTTP 写入口监听 `8428`，OTLP/gRPC 监听 `4317`，查询入口监听 `8429`，支持 `--indexed`、`--tiered`、`--async` 模式。详见[集群运维手册](docs/cluster.md)与[集群架构与一致性](docs/cluster-design.md)。

## 连接客户端

| 客户端 | 接口与示例 |
| --- | --- |
| **ZeroAgent 0.8.1** | 11.52 MiB 纯 Rust 边缘采集代理，零分配 `FlatBatch` + RW v2 Zstd 推送（37.90M s/s）、6 种 SD + 6 种 Push、`ZMSPOOL1` `io_uring` 缓冲与 `/relabel-debug`，见[ZeroAgent 手册](docs/zeroagent.md) |
| Prometheus Remote Write | `POST /api/v1/write`，支持 v1/v2 与 **Snappy / 有界 Zstd**（`Content-Encoding: snappy \| zstd`）、原生直方图与 Exemplars（`store`/`drop`/`reject`）。[配置](examples/prometheus.yaml) |
| OTLP Metrics | HTTP `POST /v1/metrics` 或 gRPC `MetricsService/Export`，二进制 Protobuf，支持 gzip、Delta/Cumulative、Exemplars 与统一 HA 去重。[Collector](examples/collector.yaml) |
| Prometheus Remote Read | `POST /api/v1/read`，支持 Snappy `SAMPLES` 与带 CRC32C 的 `STREAMED_XOR_CHUNKS`（受标签级 RBAC 约束） |
| PromQL & Exemplars | `GET` / `POST /api/v1/query`、`/api/v1/query_range`、`/api/v1/query_exemplars`、`/api/v1/format_query`、`/api/v1/parse_query` 及标签/时序/元信息接口；支持 `U__` UTF-8 标签与 `X-Prometheus-Use-Start-Timestamps`，0-ULP 对齐 Prometheus 3.17.0 |
| Grafana & 内嵌 Web UI | 开箱使用内嵌零 CDN Web UI（`http://127.0.0.1:8428/`），或使用 [Grafana 数据源](examples/grafana/datasource.yaml) / `deploy/docker/docker-compose.yml` |

## 构建与全量验收

在 OrbStack Linux 内执行：

```bash
make cluster-setup
make lint
make leaves
make unit
make zeroagent && make test-zeroagent
make compat
make verify-05
make pkg-all
```

更多前置依赖、黄金存储升级兼容测试（`upgrade_compat`）、Operator `-race` 测试、Helm 校验与属性测试种子压测见[构建与测试](docs/testing.md)。

## 开源协议

ZeroMetrics 与 ZeroAgent 基于 [Apache License 2.0](LICENSE) 开源协议发布。
