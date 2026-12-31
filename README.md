# ZeroMetrics 0.6.0

> [ZeroMetrics 首页](https://samuelsupe.github.io/zerometrics/) · [文档中心](https://samuelsupe.github.io/zerometrics/guide.html) · [快速开始](https://samuelsupe.github.io/zerometrics/start.html) · [接入指标与看板](https://samuelsupe.github.io/zerometrics/connect.html) · [PromQL](https://samuelsupe.github.io/zerometrics/promql.html) · [性能基准与报告](https://samuelsupe.github.io/zerometrics/benchmarks.html)

ZeroMetrics 在单机和 Shared Nothing 集群中使用同一套多租户接口。每个租户独立配置写入配额、补写窗口、原始保留期、降采样规则和 OpenDAL 存储绑定。PromQL 由纯 Rust 引擎 `crates/zm-promql` 原生实现（**零 Go / 零 CGO**），以 Prometheus 3.17.0 为基线，使用原始指标名始终读取原始数据。历史汇总通过 `<原名>:zm:<层名>:<统计量>` 显式查询。

**0.6.0 集群使用 v6 签名配置（`zerometrics/v6`）、ShardGroup 分段 WAL 与 CAS Blob Pool 轻量清单快照，同时保持 `ROUTING_VERSION = 5` 一致性哈希域稳定。** 不支持旧卷、旧版配置或旧版原生备份。用户请求须带单一租户编号和相应凭据。各租户逻辑隔离，物理隔离需分别部署。

集群只需常驻 `zm-insert`、`zm-select`、`zm-storage`（既可通过统一二进制 `zerometrics --role ...` 运行，也可直接部署专用角色二进制 `zm-storage`、`zm-insert`、`zm-select`、`zm-ops`）。入口独立鉴权、计算路由、联系存储副本。各存储独立维护控制面 `WAL.redb`、按 ShardGroup 分段的数据 WAL、CAS 检查点和对象清单，彼此不建立连接。运维工具只在发布、修复或备份时参与。已发布配置在签名有效期内工作，需提前续发。

- **三份同步落盘**。选 `cluster.write_mode: all`，至少使用四台参与放置的存储。检查每个槽都有符合三主机、三故障域约束的替补。可替补槽按两份原生副本读覆盖，缺少三次合格落盘确认时写入失败。
- **在线扩缩容**。签名发布依次启用双写、验证历史、切换查询和写入、等待旧请求退出，整个拓扑切换保留读写监听。可自动隔离失联成员。旧入口失去多数见证后拒绝请求，离线成员凭已完成回执逐代追赶。
- **其他确认模式**。默认 `quorum` 等两份，`fast` 等一份。`async` 可在样本进入有界内存队列时确认，存在可见性延迟和故障丢失窗口。四种模式及读覆盖要求见[一致性约定](docs/cluster-design.md#持久化与可见性)。

| 任务 | 文档与示例 |
| --- | --- |
| 单机启动、写入、查询 | [单机运维](docs/operations.md) · [基础配置](examples/standalone.yaml) · [本地分级](examples/tiers.yaml) |
| 创建租户、配额、授权、备份、删除 | [租户与冷热分层运维](docs/tenancy.md) · [S3 / MinIO 配置](examples/object-storage.yaml) |
| 部署、故障恢复和扩缩容 | [架构与一致性](docs/cluster-design.md) · [集群运维](docs/cluster.md) · [故障隔离与在线变更](docs/cluster-publication.md) · [64 范围示例](examples/cluster.yaml) · [六节点三故障域](examples/cluster-indexed.yaml) |
| 运维工具 | [数据导入导出](docs/migration.md) · [滚动升级与回退](docs/upgrade.md) · [慢查询、取消和资源治理](docs/queries.md) |
| 实现和验收 | [存储与 Zerolang](docs/architecture.md) · [构建与测试](docs/testing.md) · [Zerolang 优化与性能对比报告 (PDF)](docs/zerolang-optimization-report.pdf) · [0.5 功能验证](docs/validation-0.5.md) |

## 启动单机

以下命令均在本地 OrbStack Linux 内执行。使用发行包时，在包含压缩包和校验文件的目录执行

```bash
pkg="zerometrics-0.6.0-linux-$(uname -m)"
sha256sum --check "$pkg.tar.gz.sha256"
tar xzf "$pkg.tar.gz"
cd "$pkg"
sha256sum --check --quiet SHA256SUMS
bin=./zerometrics
```

从源码启动时，在仓库根目录构建。生产二进制仅需 Rust 1.95+、`protoc`、Make 与固定版本的 `zerolang`（零 Go/CGO 依赖；Go 1.26.10+ 仅用于运行 `bench/` 压测与上游 Prometheus 差分测试）。`make tools` 下载并校验固定版本的 zerolang。

```bash
make tools
make build
# 或构建全部角色二进制（zerometrics / zm-storage / zm-insert / zm-select / zm-ops）
cargo build --release --locked --bins
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
bin="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"
```

准备本地短期凭据并启动。示例创建两个相互隔离的租户，数据目录为 `run/local/node`。默认使用同步 WAL。演练签发器只适用于独立开发环境。

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

在同一目录的另一个 OrbStack 终端执行

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/usage"
```

凭据有效期为一小时。沿用原密钥重新签发时省略 `--init`，若授权代次已变更需指定 `--epoch`。请勿把签发密钥分发给客户端。JWT 模式默认监听回环地址，跨网络访问需在入口启用可信 TLS 代理。也可配置受信网关双向 TLS。

## 运行集群

本地演练默认启动四个存储、两个写入口、两个查询入口和一个独立修复进程。需要 Bash、OpenSSL、flock、curl 和安装了 `cryptography` 的 Python。源码环境用 `make cluster-setup` 准备依赖。发行包可使用同一 Python 环境。以下命令在仓库或解压目录运行，沿用上面的 `bin`。

```bash
export ZM_BIN="$bin"
export ZM_PYTHON="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh
```

第一条命令在 `run/v05/cluster` 新建身份、签名配置和卷，跨入口读写并检查租户隔离后停止。第二条命令保留现场运行。HTTP 写入口使用 8428，OTLP/gRPC 使用 4317，查询使用 8429。凭据位于 `run/v05/cluster/auth`。演练使用回环网络，不能替代独立故障域。

还可在两条命令中都加 `--indexed`、`--tiered` 或 `--async`，分别演练六节点分组日志、OpenDAL 分层和异步持久化。各配置使用独立目录并共用端口。签名有效期、发布步骤和恢复方法见[集群手册](docs/cluster.md)。

## 连接客户端

| 客户端 | 接口与示例 |
| --- | --- |
| Prometheus Remote Write | `POST /api/v1/write`，v1/v2 普通模式和 Snappy block。[配置](examples/prometheus.yaml)分别使用写入令牌和平台监控令牌 |
| OTLP Metrics | HTTP `POST /v1/metrics` 或 gRPC `MetricsService/Export`，二进制 Protobuf，支持 gzip 和 Delta、Cumulative。[Collector](examples/collector.yaml) 读取 `ZM_WRITE_TOKEN` |
| Prometheus Remote Read | `POST /api/v1/read`，支持 Snappy `SAMPLES` 与带 CRC32C 的 `STREAMED_XOR_CHUNKS` |
| PromQL | `GET` 或 `POST /api/v1/query`、`/api/v1/query_range`、`/api/v1/format_query` 和 `/api/v1/parse_query`，支持 Prometheus 3.x `U__` UTF-8 标签解码与 Start Timestamps（`X-Prometheus-Use-Start-Timestamps`），100% 兼容 Prometheus 3.17.0 默认标准 PromQL（2,977 官方语料 + 660 合规 0 跳过 + 681 实时差异 0 失败）。另有标签、时序及元信息接口 |
| Grafana | [Prometheus 数据源](examples/grafana/datasource.yaml) 读取 `ZM_READ_TOKEN`。每租户单独配置一个数据源，集群指向查询入口 |

Rust 管理持久化、租户目录、权限、路由版本、OpenDAL 与完整的 Prometheus 3.17.0 兼容 PromQL / Remote Read 引擎（`crates/zm-promql`，零 Go 运行时与 CGO 符号）。工作区采用严格无环 6-crate 分层（`zm-promql`、`zm-core`、`zm-storage`、`zm-cluster`、`zm-http`、`zerometrics`），提供统一二进制 `zerometrics` 与四个专用角色二进制（`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`）。Linux ARM64 与 x86_64 各有 **61 个**原生内核（双架构共 122 个静态验证 [zerolang](https://github.com/vercel-labs/zerolang) 叶函数）。批量哈希、加权放置、Remote Write v1/v2 解码、副本归并、Delta 区间筛选、原生直方图累加与缩放（`hist_scale`）、覆盖核验、修复块比较、归档过滤、倒排集合运算（`postings_union`/`postings_diff`）、ASCII/JSON 扫描（`ascii_scan`/`json_safe`）、列压缩与变长编解码（`ts_delta_decode`/`sample_ts_delta`），以及 0-ULP PromQL 向量求值（4 路 `kahan_sum`/`welford_var4`、零拷贝 `point24_*` 与线性回归）均由经严格性能门控筛选的原生内核加速（详测见 [Zerolang 优化与性能对比报告 (PDF)](docs/zerolang-optimization-report.pdf)）。运行时无需独立 Prometheus 服务、Go 工具链或 JVM。当前未提供内置控制台、规则执行或 exemplar 存储。

## 功能验收

```bash
make cluster-setup
make verify-05
make package
```

`make verify-05` 覆盖双架构内核校验、单机和集群 PromQL 差分、三种同步确认和异步写入、故障注入、修复、迁移、权限、配额、独立对象归档、删除、备份和升级。真实 MinIO 用例需要 OrbStack Linux 内可用的 Docker。先决条件和分项命令见[构建与测试](docs/testing.md)。

0.4.0 的 1,000 万活跃时序对照使用 `async`、三副本、两个租户和真实对象存储。入口确认、三份复制、磁盘进度和重启校验分别计量，见[Shared Nothing 混合读写与 VictoriaMetrics 对照](docs/cluster-performance-0.4.md)。`grouped_log` 默认关闭，启用前请阅读[卷格式说明](docs/upgrade.md#分组日志)。

历史性能数据不用于判断 0.6.0。0.3 的测试结果见[集群混合读写](docs/cluster-performance-0.3.md)和[同步落盘复测](docs/cluster-stability-0.3.md)。

## 历史集群结果

0.2.1 的高负载验证采用新卷、8 分片和 `indexed_log: true`。在一台 OrbStack 虚拟机内，1,000 万时序按 100 万点/秒写入 5 分钟，第 30 秒触发的在线 3→6→3 期间未收到 HTTP 503。整轮写入和面板查询 P99 分别为 74.1 和 120.8 ms。3 亿点全部确认，其中 28,000 点在窗口结束后 16.45 ms 内返回。第 150 秒后迁移的两轮，64 和 96 发送并发的写入 P99 分别为 122.2 和 84.0 ms。原有 0.2.0 卷仍使用原布局，不能直接切换该选项。详见[迁移步骤与复测配置](docs/cluster-scaling.md#复现配置)。

## 历史单机结果

以下是旧版单机数据，集群容量与延迟需独立测量。

**0.1.1 查询实测。** 本地 OrbStack Linux ARM64，数据库上限为 8 vCPU、16 GiB。与 VictoriaMetrics v1.159.0 使用相同的 1,005 万条时序、2.35 亿个初始样本和查询计划，每库每轮 10 分钟。交换运行顺序，采用两轮中较慢的 ZeroMetrics 和较快的 VM。

- 关闭结果缓存，区间与即时混合查询、高基数即时聚合、每秒并行写入 100 万点时查历史的吞吐比分别为 **7.46×、31.61×、8.45×**。
- 开启两侧默认结果缓存，50 个面板每 10 秒同时请求一次，整体 P99 为 **69.71 ms 对 161.64 ms**，延迟比 **2.32×**。新窗口和重复窗口分别为 1.23× 和 1.32×。
- 对 Prometheus 3.17.0 完成 2,977 项差分、660 项上游合规和 512 项批量求值对照。查看[查询验收记录](docs/query-performance.md)了解表达式范围、同机干扰、缓存和写入条件。复算方法见[验证与压测](docs/testing-0.3.md#保存与复查证据)。

**0.1.0 单机实测。** 本地 OrbStack Linux ARM64，数据库上限为 8 vCPU、16 GiB。运行前请看[数据与恢复约束](docs/operations.md)。测试输入、查询代价、失败记录和复现命令见[验收记录](docs/validation.md)。

- 默认同步 WAL 同时接收 Remote Write 和 OTLP。在 1,000 万条时序上，10 分钟内安排的 6 亿个点全部确认，写入 P99 为 33.7 ms，查询 P99 为 178.4 ms。强杀后 2.52 秒恢复读写，已确认点无缺失。增至 1,020 万条时序复测，仅计窗内安排且确认的样本，达到每秒 1,019,990 点。
- 在 1,000 万条时序下，使用相同的 Remote Write 工作负载、固定看板和 1 秒异步刷盘设置，ZeroMetrics 与 VictoriaMetrics v1.159.0 的最高重复通过档分别为每秒 1,220 万和 500 万点。稳定写入实测比为 2.44 倍。
