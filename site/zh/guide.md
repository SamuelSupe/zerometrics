---
description: ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 文档索引，覆盖快速安装、73×2 静态验证 Zerolang SIMD 内核、内置 Web UI、Exemplars、基数防爆、多云无密 IAM、OIDC+RBAC、K8s Operator 在线扩缩容、13 类对抗压测与裸机性能基准对比。
---

# 文档导览

**ZeroMetrics 0.8.2 + ZeroAgent 0.8.2** 以统一的纯 Rust 多租户架构覆盖边缘采集、单机部署与 Shared Nothing 分布式集群，并基于 [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE) 协议开源。

在原生 `io_uring`、自适应 64 点字节预算 `MIN2` 列存与 v0.8.1 13 类极端负载深度加速（TSDB 迟到写 `+26.2×`、`W2 limit=100` `+17.0×`、`stats=all` `+46.7×`、`W3` RSS `-80.3%`、100k–500k 高基数流式查询 0 误 OOM、ZeroAgent RW v1 `34.58M` / RW v2 `37.90M s/s`、Pull CPU 较 `vmagent` 低 `2.5–3.4×`、100 租户 RSS `-24.3×`）基础上，**v0.8.2** 将静态验证双架构 [Zerolang](https://github.com/vercel-labs/zerolang) SIMD 扩展至 **73×2 = 146 个原生叶函数**（每架构新增 12 个、配套 `12×2 = 24` 护栏页 C 套件），同步加速 **ZeroMetrics 与 ZeroAgent**（`MIN2` 编码 `4.31×–5.15×`、解码 `1.43×–2.15×`、`SCALED_DOD` `1.10×–1.60×`、PromQL `dense_welford_finite` `1.78×`、`accumulate_extrema` `5.4 G/s`、原生直方图 Kahan `2.08×–2.71×`、ZeroAgent Graphite `1.55×–1.99×` / Influx `1.27×–1.30×` / PromText `1.20×`，全部 0-ULP 比特级一致），并持续提供完整企业级能力：**内置零 CDN Web UI**（`/` 与 `/ui/`）、**原生持久化 Exemplars**（`ZMEX0001`）、**细粒度基数限流器**、**多云无密 Ambient IAM**（S3/GCS/Azure/OSS/COS）、**OIDC/JWKS + AST 零绕过标签级 RBAC**、**RF3 最小迁移在线弹性扩缩容与纯 Go Kubernetes Operator**、**`SIGHUP`/`POST /-/reload` 原子热重载**，以及 **v0.7.0+ 永久磁盘向后升级兼容保证**。

## 跑通第一条指标

1. [快速开始](./start.md) · 通过一键脚本、`.deb`/`.rpm`、Docker Compose 或便携 `.tar.gz` 启动 ZeroMetrics 0.8.2 单机，访问内置 Web UI（`/`），执行第一条 PromQL 查询并验证热重载。
2. [ZeroAgent 0.8.2 产品概览](./zeroagent.md) · 部署 11.52 MiB 纯 Rust 边缘采集代理，体验 Zerolang SIMD 解析、`34.58M–37.90M s/s` RW 转发、比 `vmagent` 低 `2.5–3.4×` 的 Pull CPU、RW v2 + Zstd 带宽节省与 `ZMSPOOL1` 断网零丢失缓冲。
3. [接入指标与看板](./connect.md) · 接入 ZeroAgent、Prometheus Remote Write v1/v2（Zstd/Snappy + Exemplars）、OpenTelemetry OTLP/gRPC（`:4317`），并在内置 Web UI 或 Grafana 中查看曲线。
4. [PromQL、Exemplars 与兼容性](./promql.md) · 体验 160/160 Prometheus 3.17.0 0-ULP 语义一致、高基数 0 OOM 流式聚合、`/api/v1/query_exemplars` 链路关联、TSDB 基数诊断与标签级 RBAC 隔离。

## 选择部署组件与形态

| 关注点 | [单机 TSDB](./docs/operations.md) | [Shared Nothing 集群](./docs/cluster.md) | [ZeroAgent 0.8.2 采集代理](./zeroagent.md) |
| --- | --- | --- | --- |
| 常驻进程 | 单个 `zerometrics` | `zm-insert`、`zm-select`、`zm-storage` | 单个 `zeroagent`（11.52 MiB，仅依赖 `zm-core`） |
| 默认端口 | HTTP `8428`（含 Web UI）· OTLP/gRPC `4317` | 写入 `8428` / `4317` · 查询 `8429`（含 Web UI） | HTTP `8429`（含 UI / `/relabel-debug`）· 可选 OTLP `4317` |
| 可靠性机制 | 同步 WAL（支持 `io_uring` 链式同步）与 `v0.7.0+` 双读升级 | 默认 `quorum` / `all` RF3，支持最小迁移在线弹性扩缩容 | Per-URL 隔离 `ZMSPOOL1` 磁盘缓冲（CRC32 + `io_uring`） |
| 分发与编排 | 一键脚本 / `.deb` / `.rpm` / Docker / Helm | 角色 systemd / Cluster Compose / Helm / **`zm-operator` CRD** | 独立 `.deb` / `.rpm` / Docker / Helm `zeroagent` / Operator `spec.agent` |
| 热加载与治理 | `SIGHUP` / `POST /-/reload`、Exemplars、基数防爆 | Operator 自动下发 `/-/reload` 与安全先疏散后缩容 | `SIGHUP` / `POST /-/reload`、6 种 SD、StreamAggr、边缘基数防爆 |

## 处理日常运维任务

- **生产安装、Operator 与零停机升级**。按平台查阅[部署、打包与 K8s Operator](./deploy.md)；单机 Web UI、Exemplars、基数限流与热重载见[单机配置与运维](./docs/operations.md)；从 `v0.7.0+` 原地平滑升级与集群滚动升级见[v0.7.0+ 存储兼容与滚动升级](./docs/upgrade.md)。
- **多云对象存储与零信任权限**。在[多云无密 IAM、OIDC RBAC 与分层](./docs/tenancy.md)中配置 S3/GCS/Azure/OSS/COS `credential_mode: ambient`、OIDC/JWKS 非对称验签与 AST 零绕过标签级 RBAC，并按需配置冷热分层与单租户备份。
- **采集与边缘治理**。阅读[ZeroAgent 0.8.2 使用与运维手册](./docs/zeroagent.md)配置 6 种服务发现、一致性哈希抓取分片、6 类 Push 协议、15 种 Relabel 动作、流式聚合与 `zeroagent_*` 告警规则。
- **查询诊断与弹性扩缩容**。通过 `/api/v1/status/tsdb`、`/api/v1/status/cardinality` 与[慢查询与资源治理](./docs/queries.md)排查大查询和高基数源头；通过 `POST /api/v1/admin/cluster/scale`、Operator 或[隔离故障与在线变更](./docs/cluster-publication.md)执行在线扩缩容，跨大版本数据迁移见[导入与导出数据](./docs/migration.md)。

## 理解架构、性能与验证

- **存储与集群架构**：从[数据路径与存储内核](./docs/architecture.md)了解 Rust 引擎、`ZMSEG007`（`MINI`/`MIN2`）列存与 73×2（146 个）双架构 Zerolang 原生内核的分工；集群一致性与 RF3 路由见[集群路由与一致性](./docs/cluster-design.md)。
- **TSDB + ZeroAgent 全量基准**：查看 [ZeroMetrics & ZeroAgent vs VictoriaMetrics + vmagent 裸机对比](./benchmarks.md)（含交互式四套件对比面板与 v0.8.2 73×2 Zerolang SIMD 及完整 PDF 报告）及 [v0.8.2 架构演进与工程验证](./docs/vs-victoriametrics.md)。
- **构建与回归验证**：[构建与验证](./docs/testing.md)提供全部单元测试、属性测试、黄金二进制升级兼容测试、Prometheus 3.17.0 兼容性、双引擎（`uring`/`posix`）崩溃恢复与双架构内核复验命令。
