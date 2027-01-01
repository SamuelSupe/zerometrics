简体中文 | [English](README.en.md)

# ZeroMetrics 0.7.0

[![Release v0.7.0](https://img.shields.io/badge/release-v0.7.0-2356eb.svg)](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0)
[![Rust](https://img.shields.io/badge/built%20with-Rust%20%2B%20Zerolang-0f172a.svg)](docs/architecture.md)
[![PromQL](https://img.shields.io/badge/PromQL-Prometheus%203.17.0%200--ULP-059669.svg)](https://samuelsupe.github.io/zerometrics/promql.html)
[![Linux io_uring](https://img.shields.io/badge/Linux-native%20io__uring-1e3a8a.svg)](https://samuelsupe.github.io/zerometrics/deploy.html#io-uring-ops)
[![Docs](https://img.shields.io/badge/docs-samuelsupe.github.io%2Fzerometrics-2356eb.svg)](https://samuelsupe.github.io/zerometrics/)

> **[官方网站与文档](https://samuelsupe.github.io/zerometrics/)** · **[与 VictoriaMetrics 全量对比](https://samuelsupe.github.io/zerometrics/benchmarks.html)** · **[PDF 完整对比报告 (9 页)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)** ([English PDF](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)) · **[运维打包与部署](https://samuelsupe.github.io/zerometrics/deploy.html)** · **[快速开始](https://samuelsupe.github.io/zerometrics/start.html)** · **[PromQL 兼容性](https://samuelsupe.github.io/zerometrics/promql.html)**

ZeroMetrics 是用 **Rust** 构建的高性能多租户时序数据库（零 Go / 零 CGO），内置纯 `libc` 原生 Linux **`io_uring`** 异步 I/O 与 **61 个**双架构静态验证 [zerolang](https://github.com/vercel-labs/zerolang) 原生内核。单机与 Shared Nothing 分布式集群共用同一套多租户接口与 **Prometheus 3.17.0 0-ULP 兼容**的统一 SoA 向量化 PromQL 引擎，支持 Prometheus Remote Write / Read、OpenTelemetry (OTLP HTTP/gRPC)、多租户配额、UTC 降采样层（`<原名>:zm:<层名>:<统计量>`）与 OpenDAL 对象存储冷热分层。

## ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 裸机实测

基于未修改的裸机 **`ninedb-bench`** 套件（OrbStack Linux `7.2.12-orbstack` aarch64，17 vCPU / 31.36 GiB RAM，同机背靠背运行，每次冷查类别前执行进程重启与真实 `sync && echo 3 > /proc/sys/vm/drop_caches`）。完整图表、14 条代表查询与复现细节见 **[9 页 PDF 完整对比报告](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)**（[English PDF](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)）与 **[在线交互对比页](https://samuelsupe.github.io/zerometrics/benchmarks.html)**。

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **Flush + Compact（s）** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **静态占盘（MiB · B/样本）** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720，**-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556，**-40.5%**) |
| **冷查总耗时 Cold（ms）** | **335.4** vs 847.4（**2.53×**） | **389.3** vs 3,183.3（**8.18×**） | **508.9** vs 6,617.7（**13.00×**） |
| **无缓存热查 NoCache-Warm（ms）** | **56.1** vs 487.9（**8.70×**） | **149.7** vs 1,981.7（**13.24×**） | **289.5** vs 4,898.9（**16.92×**） |
| **默认缓存热查 Cached-Warm（ms）** | **23.8** vs 198.9（**8.35×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **冷查 `syscr` 读系统调用** | **54** vs 2,232（**-97.6%**） | **134** vs 3,340（**-96.0%**） | **131** vs 3,007（**-95.6%**） |
| **峰值 RSS（写 / 冷 / 无缓存热）** | 911 / 357 / 718 vs **818 / 161 / 261 MiB** | **1,160** / 722 / 990 vs 1,352 / **466 / 783 MiB** | **1,366 / 791 / 1,146** vs 1,847 / 1,039 / 1,484 MiB |
| **252 题冷查胜负（±5%）** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T**（总计 **245W / 5L / 2T**） |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 160 题总计：**ZM 0 偏差** vs **VM 54 偏差** |

> **客观说明**：VictoriaMetrics v1.159.0 在 `medium` 静态存储（`1.725` vs `1.921 B/s`）、`medium`/`500k` 查询峰值 RSS、`500k` Flush+Compact（`1.70s` vs `1.77s`）、`1.14m` 冷重启 P50（`103.8` vs `133.2 ms`）以及 252 题中的 5 条 Cold / 12 条 NoCache-Warm 单查询上领先；百万序列级（`1.14m`）下 ZeroMetrics 在查询速度、写入、占盘与三态 RSS 全面领先。

## v0.7.0 架构演进与工程加固亮点

- **P0 统一 SoA 向量化引擎**：全面补齐 `SeriesBatch` 动态标量、`timestamp()` 兄弟节点与原生直方图算子，彻底退役旧标量回退路径，全仓 Rust 生产代码精简 **-30.2%**（`93,174 → 65,010` LOC，`-27.5%` `unsafe`）。
- **P1 持久化索引（`ZMPS0003`）**：Roaring 倒排 + 16 分片 `MmapTrigram` + 懒加载 `CatalogSnapshot`，高基数元数据查询提速最高 **52.43×**，冷重启免全量重建。
- **P2 紧凑列存段（`ZMSEG007`）**：0-ULP 精确 `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock 编码 + L0 LZ4 / L1+ 并行 Zstd 分级压缩（`--segment-compression auto`）+ 单列按需解码页缓存，百万序列较 0.6.0 冷查快 **14.04×**、占盘省 **63.2%**、冷查 RSS 省 **77.5%**。
- **原生 Linux `io_uring`**：纯 `libc` 零外部依赖实现，双缓冲波次读流水线与 WAL 链式同步，三档冷查 `enabled=1`、`fallbacks=0`、批提交比 `2.62×–4.02×`；通过 `--io-engine auto|uring|posix` 或 `ZM_IO_ENGINE` 控制。
- **系统性可靠性验证**：全仓发现并修复 **74 个**严重/高危 Bug、形式化验证/修复 **34 项**核心不变量，Rust 单元与确定性自动缩减属性测试增至 **335 项**（全量变异测试 **100% 击杀**），`crash.py` 在 `uring` 与 `posix` 双引擎均 **13/13 PASS**。详见 [v0.7.0 架构演进与工程验证](docs/vs-victoriametrics.md)。

## 快速安装与运维部署

ZeroMetrics 0.7.0 提供全套开箱即用的生产分发包（内置 `zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops` 与 `zmmigrate`，完整配置与 `io_uring` 调优见 [部署与打包方案](https://samuelsupe.github.io/zerometrics/deploy.html)）：

```bash
# 1. 一键脚本安装（自动校验 SHA-256；支持 --version v0.7.0 / --systemd / --from-tar / --uninstall）
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.7.0 --systemd

# 2. Debian / Ubuntu (.deb)
sudo dpkg -i "zerometrics_0.7.0_$(dpkg --print-architecture).deb"
sudo systemctl enable --now zerometrics

# 3. RHEL / Rocky / Alma / Fedora (.rpm)
sudo dnf install -y "./zerometrics-0.7.0-1.$(uname -m).rpm"

# 4. Docker Compose（单机 + 预置数据源 Grafana / 3 节点 HA 集群）
docker compose -f deploy/docker/docker-compose.yml up -d
docker compose -f deploy/docker/docker-compose.cluster.yml up -d

# 5. Kubernetes Helm v3 Chart（支持 mode=standalone / cluster + ServiceMonitor / PDB / NetworkPolicy）
helm upgrade --install zm deploy/helm/zerometrics --namespace monitoring --create-namespace

# 6. Homebrew（Linux）与本地多架构打包
brew install --formula packaging/homebrew/zerometrics.rb
make pkg-all && make pkg-helm
```

## 文档导航

| 任务 | 文档与示例 |
| --- | --- |
| 运维打包、Docker、Helm 与 `io_uring` 调优 | [部署与打包方案](https://samuelsupe.github.io/zerometrics/deploy.html) · [单机运维](docs/operations.md) · [基础配置](examples/standalone.yaml) · [本地分级](examples/tiers.yaml) |
| 性能对比与架构演进 | [ZeroMetrics vs VictoriaMetrics 在线对比](https://samuelsupe.github.io/zerometrics/benchmarks.html) · [9 页对比报告 (PDF)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf) ([English PDF](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)) · [v0.7.0 架构与验证摘要](docs/vs-victoriametrics.md) |
| 创建租户、配额、授权、备份、删除 | [租户与冷热分层运维](docs/tenancy.md) · [S3 / MinIO 配置](examples/object-storage.yaml) |
| 部署、故障恢复和扩缩容 | [架构与一致性](docs/cluster-design.md) · [集群运维](docs/cluster.md) · [故障隔离与在线变更](docs/cluster-publication.md) · [64 范围示例](examples/cluster.yaml) · [六节点三故障域](examples/cluster-indexed.yaml) |
| 运维工具与查询治理 | [数据导入导出](docs/migration.md) · [滚动升级与回退](docs/upgrade.md) · [慢查询、取消和资源治理](docs/queries.md) |
| 实现内核与复验测试 | [存储与 Zerolang](docs/architecture.md) · [构建与测试](docs/testing.md) · [Zerolang SIMD 评估报告 (PDF)](docs/zerolang-optimization-report.pdf) ([English PDF](docs/zerolang-optimization-report-en.pdf)) |

## 启动单机演练（便携 `.tar.gz` 或源码）

以下命令均在 Linux（或本地 OrbStack Linux）内执行。使用便携发行包时，下载并校验对应架构压缩包：

```bash
pkg="zerometrics-0.7.0-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$url/$pkg.tar.gz" && curl -fLsS -O "$url/$pkg.tar.gz.sha256"
sha256sum --check "$pkg.tar.gz.sha256"
tar xzf "$pkg.tar.gz"
cd "$pkg"
sha256sum --check --quiet SHA256SUMS
bin=./zerometrics
```

从源码构建时，生产二进制仅需 Rust 1.95+、`protoc`、Make 与固定版本的 `zerolang`（零 Go / CGO 依赖；Go 仅用于运行 `bench/` 与上游 Prometheus 差分测试）：

```bash
make tools
make build-all
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
bin="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"
```

签发本地短期演练凭据并启动单机实例（数据目录 `run/local/node`，默认同步 WAL 与 `io_engine: auto`）：

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

在另一个终端验证就绪状态、PromQL 与运行指标：

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/usage"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" | grep -E '^zerometrics_(io_uring|zerolang)_'
```

## 运行 Shared Nothing 集群

**0.7.0 集群沿用 v6 签名配置（`zerometrics/v6`）、ShardGroup 分段 WAL 与 CAS Blob Pool 轻量清单快照，保持 `ROUTING_VERSION = 5` 一致性哈希域稳定。** 集群只需常驻 `zm-insert`、`zm-select`、`zm-storage`（既可通过统一二进制 `zerometrics --role ...` 运行，也可直接部署专用角色二进制），支持 `quorum`（默认）、`all`（三份同步落盘）、`fast` 与 `async` 四种确认模式，以及在线扩缩容与单槽位损坏隔离。

```bash
export ZM_BIN="$bin"
export ZM_PYTHON="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh
```

HTTP 写入口监听 `8428`，OTLP/gRPC 监听 `4317`，查询入口监听 `8429`，支持 `--indexed`、`--tiered`、`--async` 模式。详见[集群运维手册](docs/cluster.md)与[架构与一致性](docs/cluster-design.md)。

## 连接客户端

| 客户端 | 接口与示例 |
| --- | --- |
| Prometheus Remote Write | `POST /api/v1/write`，支持 v1/v2 普通模式和 Snappy block。[配置](examples/prometheus.yaml)分别使用写入令牌和平台监控令牌 |
| OTLP Metrics | HTTP `POST /v1/metrics` 或 gRPC `MetricsService/Export`，二进制 Protobuf，支持 gzip、Delta/Cumulative 与统一 HA 去重。[Collector](examples/collector.yaml) 读取 `ZM_WRITE_TOKEN` |
| Prometheus Remote Read | `POST /api/v1/read`，支持 Snappy `SAMPLES` 与带 CRC32C 的 `STREAMED_XOR_CHUNKS` |
| PromQL | `GET` / `POST /api/v1/query`、`/api/v1/query_range`、`/api/v1/format_query`、`/api/v1/parse_query` 及标签/时序/元信息接口；支持 `U__` UTF-8 标签与 `X-Prometheus-Use-Start-Timestamps`，0-ULP 对齐 Prometheus 3.17.0（`2,977` 语料 + `660` 合规 0 跳过 + `681` 实时差分 0 失败 + `160/160` 裸机 Oracle 语义一致） |
| Grafana | [Prometheus 数据源](examples/grafana/datasource.yaml) 读取 `ZM_READ_TOKEN`，或直接使用 `deploy/docker/docker-compose.yml` 一键启动预置数据源的 Grafana |

## 构建与全量验收

在 OrbStack Linux 内执行：

```bash
make cluster-setup
make lint
make leaves
make unit
make compat
make verify-05
make pkg-all
```

更多前置依赖、属性测试种子压测（`ZM_PROP_SEED` / `ZM_PROP_CASES`）与分项回归命令见[构建与测试](docs/testing.md)。
