---
layout: home

hero:
  name: ZeroMetrics
  text: 0.6.0 纯 Rust + Zerolang 时序数据库
  tagline: 零 Go / 零 CGO · 61×2 双架构静态验证 SIMD 内核 · 100% Prometheus 3.17.0 标准 PromQL 兼容 · Shared Nothing 多租户冷热分层
  image:
    src: /logo.svg
    alt: ZeroMetrics Logo
  actions:
    - theme: brand
      text: 快速开始
      link: /docs/operations
    - theme: alt
      text: PromQL 100% 兼容
      link: /promql
    - theme: alt
      text: Zerolang 性能报告
      link: /benchmarks
    - theme: alt
      text: Release v0.6.0
      link: https://github.com/SamuelSupe/zerometrics/releases/tag/v0.6.0

features:
  - icon: 🦀
    title: 纯 Rust 零 CGO 引擎
    details: 严格无环 6-crate 分层工作区（zm-promql / zm-core / zm-storage / zm-cluster / zm-http / zerometrics），生产二进制零 Go 运行时与 CGO 符号，支持统一二进制与专用角色二进制独立部署。
  - icon: ⚡
    title: 61×2 静态验证 Zerolang SIMD 内核
    details: Linux ARM64（12.68 KiB）与 x86_64（14.98 KiB）镜像对等的 122 个原生叶函数，经 zero verify-leaf 与双架构 Guard-Page 校验，ELF R-X 段逐字节核验 61/61，支持 --no-zerolang 无损回退。
  - icon: 🎯
    title: 100% Prometheus 3.17.0 标准 PromQL
    details: 原生 Rust 实现完整词法/语法解析、类型检查、0-ULP 求值、原生指数直方图、Start Timestamps 与 U__ UTF-8 标签解码，通过 2,977 语料 + 660 合规（0 跳过）+ 681 实时差分（0 失败）。
  - icon: 🧱
    title: Shared Nothing 集群与在线扩缩容
    details: zerometrics/v6 签名配置与 ROUTING_VERSION = 5 一致性哈希；存储节点零互联、无选举；支持 all / quorum / fast / async 四种确认模式、三份同步动态替补与保留读写监听的在线扩缩容。
  - icon: ☁️
    title: 原生多租户与 OpenDAL 冷热分层
    details: 单机与集群共用多租户鉴权、配额账本、慢查询治理与在线取消；支持本地降采样汇总层与 S3 / MinIO 对象存储冷归档，每副本独立对象前缀与在线租户备份恢复。
  - icon: 🛡️
    title: 双架构互换与崩溃恢复全链路验证
    details: 18 项 make verify-05 门禁覆盖 ARM64 / x86_64 混合架构滚动互换、13/13 崩溃注入 exactly-once 恢复、真实 MinIO 故障演练及 206/206 三路端到端 SHA-256 零误差校验。
---

## 0.6.0 核心实测指标

<div class="zm-kpi-grid">
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">静态验证原生叶内核</div>
    <div class="zm-kpi-value">61 × 2 = 122</div>
    <div class="zm-kpi-sub">ARM64 12.68 KiB / x86_64 14.98 KiB · ELF R-X 逐字节核验 61/61</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">Prometheus 3.17.0 标准兼容</div>
    <div class="zm-kpi-value">100% 0-Skip</div>
    <div class="zm-kpi-sub">2,977 差分语料 + 660 合规 0 跳过 + 681 实时差分 0 失败</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">10M 序列无缓存查询 vs VM</div>
    <div class="zm-kpi-value">14.16× / 41.12×</div>
    <div class="zm-kpi-sub">range 4,012 QPS · 5 万序列高基数聚合 379 QPS · 内存省 7%–24%</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">空闲 VM 三路 E2E 加速</div>
    <div class="zm-kpi-value">1.214× / 22.20×</div>
    <div class="zm-kpi-sub">31 项几何均值 1.214× vs 纯 Rust · 复合列式范围跃迁 9.89×–22.20×</div>
  </div>
</div>

## 快速体验（Release v0.6.0）

从 [GitHub Releases v0.6.0](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.6.0) 下载对应架构（`aarch64` 或 `x86_64`）的 Linux 发行包，校验 SHA-256 后即可在几秒内拉起单机多租户实例：

```bash
arch=$(uname -m)
pkg="zerometrics-0.6.0-linux-${arch}"
base_url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.6.0"

curl -fsSLO "${base_url}/${pkg}.tar.gz"
curl -fsSLO "${base_url}/${pkg}.tar.gz.sha256"
sha256sum --check "${pkg}.tar.gz.sha256"

tar xzf "${pkg}.tar.gz" && cd "${pkg}"
sha256sum --check --quiet SHA256SUMS

# 生成本地演练凭据（租户 101 & 202），校验配置并启动单机节点
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
./zerometrics --config examples/standalone.yaml --check-config
./zerometrics --config examples/standalone.yaml
```

在另一个终端验证就绪状态、PromQL 求值与租户用量接口：

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers \
  "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/usage"
```

更多单机与多租户操作请查看 [单机运维手册](/docs/operations)、[租户与冷热分层运维](/docs/tenancy) 与 [0.6.0 集群运维](/docs/cluster)。

## 架构概览：6-Crate 无环分层与 Shared Nothing 集群

ZeroMetrics 0.6.0 在单机与 Shared Nothing 集群中复用同一套多租户契约、存储列格式、Zerolang 叶内核与纯 Rust PromQL 引擎：

```text
 Remote Write v1/v2 · OTLP (HTTP/gRPC)        PromQL · Remote Read · Metadata
                 │                                          │
            zm-insert  ───────┐                ┌────── zm-select
                              │      mTLS      │  (zm-promql 纯 Rust 引擎)
                        ┌─────┴────────────────┴─────┐
                        │  zm-storage（无互联、无选举）  │
                        │   A       B       C       D │  ShardGroup 分段 WAL
                        │   │       │       │       │ │  + CAS Blob Pool 快照
                        │ 前缀 A  前缀 B  前缀 C  前缀 D │  可选 OpenDAL S3/MinIO
                        └─────────────────────────────┘
```

| Workspace Crate | 依赖边界 | 核心职责 |
| --- | --- | --- |
| `crates/zm-promql` | 纯叶 crate（无内部依赖） | Prometheus 3.17.0 标准 PromQL 解析、类型检查、0-ULP 求值、原生直方图与 Remote Read 编解码 |
| `crates/zm-core` | 纯叶 crate（无内部依赖） | 规范标签模型、倒排字典、Delta 状态机、61×2 双架构静态验证 Zerolang SIMD 叶内核 |
| `crates/zm-storage` | 仅依赖 `zm-core` | 稀疏二级分页 `Head`、单机分层目录与配额账本、WAL、不可变分段、降采样汇总与 OpenDAL 冷层 |
| `crates/zm-cluster` | `zm-core` + `zm-promql` + `zm-storage` | `zerometrics/v6` 签名配置、控制/数据分离分段 WAL、`ShardGroup` 并行管线、CAS Blob Pool 与跨槽下推 |
| `crates/zm-http` | 依赖以上四层 | 统一 HTTP / gRPC 入口、并发 mTLS 接入、OTLP 转换与慢查询治理 / 在线取消 |
| 根 crate `zerometrics` | Facade + 二进制入口 | 统一入口 `zerometrics` 以及专用角色二进制 `zm-storage`、`zm-insert`、`zm-select`、`zm-ops` |

深入阅读：[数据路径与 Zerolang 内核](/docs/architecture) · [0.6.0 集群架构](/docs/cluster-design) · [Prometheus 3.17.0 兼容详情](/promql) · [0.6.0 完整性能评估](/benchmarks)
