---
description: 从快速安装、运维打包到集群运维的 ZeroMetrics 0.7.0 文档索引，包含 Prometheus、OpenTelemetry、Grafana 接入步骤与裸机性能基准对比。
---

# 文档导览

ZeroMetrics 0.7.0 用同一套多租户接口提供单机与 Shared Nothing 分布式集群服务。0.7.0 引入统一 SoA 向量化查询引擎、`ZMPS0003` 持久化倒排与 `MmapTrigram`、`ZMSEG007` 紧凑列存格式、原生 Linux `io_uring` 异步 I/O，以及完整的生产级多格式运维打包体系。

## 跑通第一条指标

1. [快速开始](./start.md) · 通过一键脚本、`.deb`/`.rpm` 或便携 `.tar.gz` 启动单机，创建本地凭据并用 `vector(1)` 验证入口就绪。
2. [部署与打包方案](./deploy.md) · 生产级 systemd 服务托管、Docker Compose（含 Grafana 与 3 节点 HA）、Kubernetes Helm v3 Chart、Homebrew 及 Linux `io_uring` 调优。
3. [接入 Prometheus](./connect.md#prometheus) 或 [OpenTelemetry](./connect.md#opentelemetry) · 写入真实样本，检查采集器能否正常发送数据。
4. [用 PromQL 查询](./promql.md) · 选择时间窗口、步长和数据层，再[配置 Grafana 数据源](./connect.md#grafana)查看曲线。

## 选择部署方式

| 关注点 | [单机](./docs/operations.md) | [Shared Nothing 集群](./docs/cluster.md) |
| --- | --- | --- |
| 常驻进程 | 一个 `zerometrics` | `zm-insert`、`zm-select`、`zm-storage` |
| 本地示例端口 | HTTP 读写共用 `8428` | 写入 `8428`、查询 `8429` |
| 写入确认 | 默认同步 WAL（支持 `io_uring` 链式同步） | 默认 `quorum`（两份副本确认），可选 `all` / `fast` / `async` |
| 运维分发 | 一键脚本 / `.deb` / `.rpm` / Docker / Helm | 专用角色 systemd 单元 / Cluster Compose / Helm `mode=cluster` |
| 恢复方式 | 检查点与本地 WAL（支持 `footer_and_index` 快速校验） | 副本修复、损坏槽位隔离、替换存储或恢复备份 |

两个示例都使用 `4317` 接收 OTLP/gRPC。每次业务请求只携带一个租户的身份和相应权限。需要物理隔离时，分别部署实例或集群。

## 处理运维任务

- **生产安装与升级**。按目标平台查阅[部署与打包方案](./deploy.md)，根据[单机配置与运维](./docs/operations.md)调优 `io_uring`、压缩级别与段校验策略，升级前阅读[滚动升级与回退](./docs/upgrade.md)。
- **调整租户策略**。配置[读写权限](./docs/tenancy.md#身份与权限)、[写入配额](./docs/tenancy.md#配额与排查)和[冷热分层](./docs/operations.md#分级与降采样)，将冷数据[归档到对象存储](./docs/tenancy.md#opendal-存储绑定)。
- **排查请求异常**。先检查[服务指标](./docs/operations.md#诊断与监控)（含 `zerometrics_io_uring_*`），再按请求排查[慢查询和资源限制](./docs/queries.md)，或检查[写入重试与过载](./docs/operations.md#确认、重试和过载)。
- **变更拓扑与迁移数据**。根据[副本放置约束](./docs/cluster-design.md#放置与动态备用副本)规划容量，按[在线变更步骤](./docs/cluster-publication.md)调整节点；跨版本迁移使用[导入与导出](./docs/migration.md)，恢复时选择[单租户备份](./docs/tenancy.md#独立备份与恢复)或[整集群备份](./docs/cluster.md#整集群备份与恢复)。

## 理解实现、性能与验证

- **架构与一致性**：从[写入、存储到查询的数据路径](./docs/architecture.md)了解 Rust 引擎与 61 个双架构 Zerolang 原生内核的分工；集群场景重点关注[持久化与可见性](./docs/cluster-design.md#持久化与可见性)与[租户隔离边界](./docs/tenancy.md#部署边界)。
- **性能对比与架构演进**：查看 [ZeroMetrics vs VictoriaMetrics 全量裸机对比](./benchmarks.md)（含 9 页完整 PDF 报告与交互式三规模面板）和 [v0.7.0 架构演进与工程验证](./docs/vs-victoriametrics.md)。
- **构建与测试**：[构建与验证](./docs/testing.md)提供 335 项单元/属性测试、Prometheus 3.17.0 兼容性、双引擎（`uring`/`posix`）崩溃恢复与双架构内核复验命令。
