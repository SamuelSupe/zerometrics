---
description: 从安装到集群运维的 ZeroMetrics 0.6.0 文档索引，包含 Prometheus、OpenTelemetry、Grafana 的接入步骤和架构说明。
---

# 文档导览

ZeroMetrics 0.6.0 用同一套接口提供单机和集群服务。第一次使用时，可以先在单机上完成一次写入和查询。切换到集群时，写入和查询各有独立入口。

## 跑通第一条指标

1. [快速开始](./start.md) · 下载 Linux 发行包，创建本地凭据，用 `vector(1)` 确认查询入口可用。
2. [接入 Prometheus](./connect.md#prometheus) 或 [OpenTelemetry](./connect.md#opentelemetry) · 写入真实样本，检查采集器能否正常发送数据。
3. [用 PromQL 查询](./promql.md) · 选择时间窗口、步长和数据层，再[配置 Grafana 数据源](./connect.md#grafana)查看曲线。

## 选择部署方式

| 关注点 | [单机](./docs/operations.md) | [Shared Nothing 集群](./docs/cluster.md) |
| --- | --- | --- |
| 常驻进程 | 一个 `zerometrics` | 写入口、查询入口、存储节点 |
| 本地示例端口 | HTTP 读写共用 `8428` | 写入 `8428`、查询 `8429` |
| 写入确认 | 默认同步 WAL | 默认等待两份副本确认 |
| 恢复方式 | 检查点与本地 WAL | 副本修复、替换存储或恢复备份 |

两个示例都使用 `4317` 接收 OTLP/gRPC。每次业务请求只携带一个租户的身份和相应权限。需要物理隔离时，分别部署实例或集群。

## 处理运维任务

- **调整租户策略**。配置[读写权限](./docs/tenancy.md#身份与权限)、[写入配额](./docs/tenancy.md#配额与排查)和[冷热分层](./docs/operations.md#分级与降采样)，将冷数据[归档到对象存储](./docs/tenancy.md#opendal-存储绑定)。
- **排查请求异常**。先检查[服务指标](./docs/operations.md#诊断与监控)，再按请求排查[慢查询和资源限制](./docs/queries.md)，或检查[写入重试与过载](./docs/operations.md#确认、重试和过载)。
- **变更拓扑或版本**。根据[副本放置约束](./docs/cluster-design.md#放置与动态备用副本)规划容量，按[在线变更步骤](./docs/cluster-publication.md)调整节点。更换兼容版本的二进制前，先阅读[升级与回退](./docs/upgrade.md)。
- **迁移或恢复数据**。跨版本迁移使用[导入与导出](./docs/migration.md)。恢复时按范围选择[单租户备份](./docs/tenancy.md#独立备份与恢复)或[整集群备份](./docs/cluster.md#整集群备份与恢复)。

## 了解实现与验证方式

从[写入、存储到查询的数据路径](./docs/architecture.md)了解 Rust 引擎与 Zerolang 内核的分工。集群场景还需关注[持久化与可见性](./docs/cluster-design.md#持久化与可见性)和[租户隔离边界](./docs/tenancy.md#部署边界)。

[性能基准与报告](./benchmarks.md)列出查询吞吐、尾延迟、冷启动时间和测试环境。[构建与验证](./docs/testing.md)提供兼容性、故障恢复与双架构内核的复验命令。
