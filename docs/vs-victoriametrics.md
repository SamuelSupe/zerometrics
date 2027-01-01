# ZeroMetrics 0.7.0 架构演进、工程验证与 VictoriaMetrics 对比摘要

本文汇总 **ZeroMetrics 0.7.0**（`main` @ `c5ef068`）相对 0.6.0 的架构演进、工程极限加固成果，以及在未修改裸机 `ninedb-bench` 上与 **VictoriaMetrics v1.159.0** 和 **Prometheus 3.17.0** 的实测结论。

- **完整 9 页矢量图表 PDF 报告**：[ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 裸机对比报告 (PDF)](zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)
- **Zerolang 原生内核专题报告**：[Zerolang SIMD 内核优化与性能评估 (PDF)](zerolang-optimization-report.pdf)

## 一、裸机 `ninedb-bench` 核心实测（ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0）

测试在 OrbStack Linux（`ubuntu`，`7.2.12-orbstack` aarch64，17 vCPU / 31.36 GiB RAM，原生 Linux 文件系统）上背靠背运行未修改的 `ninedb-bench`，每次冷查类别前执行进程重启与真实 `sync && echo 3 > /proc/sys/vm/drop_caches`。

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **Flush + Compact（s）** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **静态占盘（MiB · B/样本）** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720，**-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556，**-40.5%**) |
| **冷重启 WaitReady P50（ms）** | **103.3** vs 104.6 | **102.8** vs 103.3 | 133.2 vs **103.8** |
| **Cold Total（ms）** | **335.4** vs 847.4（**2.53×**） | **389.3** vs 3,183.3（**8.18×**） | **508.9** vs 6,617.7（**13.00×**） |
| **NoCache-Warm Total（ms）** | **56.1** vs 487.9（**8.70×**） | **149.7** vs 1,981.7（**13.24×**） | **289.5** vs 4,898.9（**16.92×**） |
| **Cached-Warm Total（ms）** | **23.8** vs 198.9（**8.35×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **Cold 磁盘读 / `syscr`** | **305.8 MiB / 54** vs 309.5 MiB / 2,232 | **253.0 MiB / 134** vs 429.5 MiB / 3,340 | **224.3 MiB / 131** vs 474.3 MiB / 3,007 |
| **峰值 RSS（写 / 冷 / 无缓存热）** | 911 / 357 / 718 vs **818 / 161 / 261 MiB** | **1,160** / 722 / 990 vs 1,352 / **466 / 783 MiB** | **1,366 / 791 / 1,146** vs 1,847 / 1,039 / 1,484 MiB |
| **单查询胜负（Cold ±5%）** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 项实质偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 未跑 Prometheus |
| **`io_uring` 冷查遥测** | `enabled=1`，1,477/392（**3.77×**），`fallbacks=0` | `enabled=1`，1,283/360（**3.56×**），`fallbacks=0` | `enabled=1`，1,075/410（**2.62×**），`fallbacks=0` |

### 客观边界（VictoriaMetrics 领先项）

- **中等基数占盘与中低基数查询内存**：`medium` 静态占盘 VM 更小（`1.725` vs `1.921 B/s`）；`medium` 三态峰值 RSS 与 `highcard-500k` 查询峰值 RSS 均由 VM 领先（至 `highcard-1.14m` 百万序列规模，ZM 三态峰值 RSS 全面低于 VM）。
- **单点运维与少数单查询**：`highcard-500k` Flush+Compact VM 略快（`1.70s` vs `1.77s`）；`highcard-1.14m` 冷重启 P50 VM 略快（`103.8 ms` vs `133.2 ms`）；全部 252 题中 VM 在 5 题 Cold、12 题 NoCache-Warm（其中 11 题为 sub-0.1ms 极短查询，另有 `1.14m` `Q64` `0.70` vs `1.49 ms`）与 10 题 Cached-Warm 上领先。

## 二、`v0.6.0 → v0.7.0` 架构演进

| 规模 | 指标 | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | 变化幅度 |
| --- | --- | ---: | ---: | ---: |
| `medium` | Cold / NoCache-Warm（ms） | 1,069.9 / 588.9 | **335.4 / 56.1** | **3.19× / 10.50×** |
| | 静态存储（B/样本） | 6.04 | **1.92** | **-68.2%** |
| `highcard-500k` | Cold / NoCache-Warm（ms） | 3,553.6 / 2,862.5 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | 静态存储（B/样本） / 冷查 RSS | 8.60 / 2,220.7 MiB | **2.11 / 722.3 MiB** | **-75.5% / -67.5%** |
| `highcard-1.14m` | Cold / NoCache-Warm（ms） | 7,144.7 / 6,653.3 | **508.9 / 289.5** | **14.04× / 22.98×** |
| | 写入吞吐（M/s） | 6.26 | **7.46** | **+19.2%** |
| | 静态存储（B/样本） / 冷查 RSS / 冷启 P50 | 10.59 / 3,507.7 MiB / 466.0 ms | **3.90 / 790.6 MiB / 133.2 ms** | **-63.2% / -77.5% / 3.50×** |

### 核心子系统升级

1. **P0 · 统一 SoA 向量化查询引擎**：补齐 `SeriesBatch` 动态标量（`ScalarSource::Steps`）、`timestamp()` 兄弟节点、原生直方图与分块并发子查询，彻底退役旧标量路径并修复 `smoothed` 平方扫描与 Morsel 预算绕过。
2. **P1 · 持久化倒排与 Trigram 索引（`ZMPS0003`）**：将 Roaring 倒排、16 分片 `MmapTrigram` 与 `CatalogSnapshot` 直接落盘，冷重启不再全量重建倒排；重启后写路径采用增量 delta 叠加，消除高基数首次写锁尖刺；`Suffix` 与子串正则统一接入 Trigram + SIMD 预过滤。
3. **P2 · 紧凑列存段格式（`ZMSEG007`）**：引入 0-ULP 精确的 `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock 编码、分级并行 Zstd 压缩（`--segment-compression auto`）与 `OnceLock<DecodedCol>` 单列按需解码页缓存，落盘文件稳定保持 11 个。
4. **原生 Linux `io_uring` 异步 I/O**：纯 `libc` 实现（零外部依赖），覆盖段冷读双缓冲波次流水线、WAL `IOSQE_IO_LINK` 顺序写链与 `fadvise` 预取，冷查 `syscr` 降低 **95.6%–97.6%**，支持 `auto|uring|posix` 运行时切换与完整 `/metrics` 指标暴露。

## 三、工程极限加固与全量验证

ZeroMetrics 0.7.0 在不新增任何外部 Rust 依赖（`Cargo.toml` / `Cargo.lock` 保持锁定零增项）的前提下完成了系统性精简与形式化加固：

- **生产代码大幅精简**：全仓 Rust 生产代码由 `93,174` 行精简至 `65,010` 行（**-30.2%**，删除 48 个冗余/遗留文件，其中 `zm-promql` **-47.6%**、`zm-core` **-40.4%**、`zm-http` **-35.1%**），`unsafe` 计数降低 **-27.5%**（`149 → 108`），零 `#[rustfmt::skip]`。
- **74 个严重/高危 Bug 修复与 34 项不变量闭环**：覆盖 `io_uring` 异常路径 DMA UAF、RE2 正则规范化失配、`ZMPS0003` 校验和加固、`WalMode::Async` `defs_durable` 屏障、OTLP 嵌套 `any()` 指数膨胀 DoS、PromQL `B1–B17` 语义/预算/溢出缺陷、集群分段 WAL 中段损坏隔离与 GDPR 共享段物理擦除验证。
- **确定性属性测试与 100% 变异击杀**：内置零外部依赖属性测试与反例缩减框架（`ZM_PROP_SEED` / `ZM_PROP_CASES`），Rust 测试扩充至 **335 项**（`+84` 项，0 删除），74 项修复经逐项回退变异测试 **100% 击杀**。
- **全量回归通过**（OrbStack Linux `c5ef068`）：
  - `make lint` + `--no-default-features` 双重检查 + `x86_64-unknown-linux-gnu` 跨架构编译：**PASS**
  - `make leaves` & `make linked`（61/61 双架构 Zerolang 叶子内核）：**PASS**
  - `make unit`（Rust 331 + Go + Python 27）+ `ZM_PROP_SEED=1..3 ZM_PROP_CASES=256` + `zm-core --doc`：**PASS**
  - `make faults`：`tests/crash.py` 在 `ZM_IO_ENGINE=uring`（13/13）与 `ZM_IO_ENGINE=posix`（13/13）双路径：**PASS**
  - `make compat`：`compare.py` **2,977/2,977**、`compliance.sh` **660/660 (0 skipped)**、`differential.py` **681/681 (0 failures)**：**PASS**
  - `make cluster-compat` / `migration-check` / `upgrade-check` / `tenancy-check` (7/7) / `object-check` (8/8) / `tenant-faults` (5/5) / `cluster-check` (21/21 含 `windows.py` 571/571)：**ALL PASS**
