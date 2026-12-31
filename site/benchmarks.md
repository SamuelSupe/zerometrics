# 0.6.0 Zerolang SIMD 优化与性能对比报告

ZeroMetrics 0.6.0 围绕 **PromQL 向量与原生直方图计算**、**存储列编解码与 OTLP 写入**、**倒排索引与标签扫描** 三大热点域，对 **20 项新增候选 Zerolang SIMD 内核**（外加 1 项既有内核审计）执行了严格的性能门控筛选：**只有实测显著优于 LLVM 20 / 纯 Rust、满足 0-ULP 精度并通过双架构 Guard-Page 边界校验的 10 项获胜内核被合入 `kernels/` 并默认启用**；其余 10 项则诚实退回纯 Rust，并沉淀为高收益算法与内存布局优化。

<div class="zm-kpi-grid">
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">双架构静态验证叶内核</div>
    <div class="zm-kpi-value">61 × 2 = 122</div>
    <div class="zm-kpi-sub">51 → 61 叶 · ARM64 12.68 KiB / x86_64 14.98 KiB</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">严格性能门控筛选</div>
    <div class="zm-kpi-value">10 入选 / 10 拒绝</div>
    <div class="zm-kpi-sub">零负优化原则 · 微基准峰值 5.13×</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">空闲 VM 三路 E2E 几何均值</div>
    <div class="zm-kpi-value">1.214× vs 纯 Rust</div>
    <div class="zm-kpi-sub">31 项主套件 · 峰值 3.41× 极值 / 22.20× 列式范围</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">真实触发与位级一致性</div>
    <div class="zm-kpi-value">37 核 · 206/206</div>
    <div class="zm-kpi-sub">10/10 新增内核实证触发 · HTTP JSON SHA-256 零误差</div>
  </div>
</div>

## 一、20 项新增候选性能门控决策矩阵

微基准采用进程内成对交替 `CLOCK_THREAD_CPUTIME_ID`（预热 + 11–21 轮中位数 + `black_box`），运行于 OrbStack Linux ARM64（18 vCPU / 31.36 GiB RAM，`rustc 1.100.1`，`zero 0.18.2`）。

### 1.1 入选并默认启用的 10 项双架构获胜内核（51 → 61 叶函数）

| 内核名称 | 所属域 | 触发阈值 | ARM64 / x86_64 体积 | 微基准加速比（vs 最优纯 Rust） | 核心算法与收益机理 |
| --- | --- | --- | --- | --- | --- |
| `welford_var4` | PromQL | `n >= 4`（4 路等长） | `292 B / 1,076 B` | <span class="zm-badge zm-badge-win">3.07×–4.23×</span> | 4 序列锁步 2×2 NEON Welford+Kahan，0-ULP 精度，消除 5 分支/样本 |
| `point24_extrema` | PromQL | `n >= 12` | `192 B / 333 B` | <span class="zm-badge zm-badge-win">1.47×–2.35×</span> | 单趟 24B 步幅 min/max + 特殊值检测，彻底消除 `bits_buf` 堆拷贝（较旧版快 8.5×–18×） |
| `point24_clamp` | PromQL | `n >= 8` | `108 B / 350 B` | <span class="zm-badge zm-badge-win">1.80×–5.13×</span> | 原地 24B 无分支 NEON `fmin.2d`/`fmax.2d`，复刻 Go `math.Max/Min`（较旧版最高 7.09×） |
| `point24_div_scalar` | PromQL | `n >= 64` | `180 B / 186 B` | <span class="zm-badge zm-badge-win">1.02×–1.67×</span> | 双流水 2 路 NEON `fdiv.2d` 覆盖 `x/k` 与 `k/x`，突破标量除法延迟瓶颈 |
| `hist_scale` | 原生直方图 | `n >= 64` 桶 | `220 B / 512 B` | <span class="zm-badge zm-badge-win">乘 1.21×–2.03× / 除 1.93×</span> | 8 路缩放融合零桶检测（`fcmeq #0.0`），无新增零桶时直接跳过 `compact()` |
| `ts_delta_decode` | 存储编解码 | `dst >= 32` | `1,512 B / 1,070 B` | <span class="zm-badge zm-badge-win">1.02×–4.00×</span> | NEON 8×2B / 8×1B 前缀和解码 + 单调性校验，加速不规则时间列扫描（较旧版最高 8.44×） |
| `sample_ts_delta` | 存储编解码 | `n >= 17` | `1,096 B / 544 B` | <span class="zm-badge zm-badge-win">1.25×–2.81×</span> | 直接按 32B 步幅读取 `SampleRef` 编码差分，消除堆上 `Vec` 拷贝 |
| `postings_union` | 倒排索引 | `min >= 32` | `388 B / 640 B` | <span class="zm-badge zm-badge-win">2.04×–3.60×</span> | 4×4 SIMD 双调归并 + 16B 快速写回，优化 `=~` 多值正则与 Small 倒排合并 |
| `postings_diff` | 倒排索引 | `min >= 16` | `384 B / 370 B` | <span class="zm-badge zm-badge-win">1.21×–5.02×</span> | 4×4 SIMD 块跳过 + 掩码过滤，加速 `!=` 与 `!~` 排除匹配（较二分快至 10×） |
| `ascii_scan` | 标签/字符串 | `>= 193B` 非 64B 倍数 | `220 B / 271 B` | <span class="zm-badge zm-badge-win">1.50×–2.45×</span> | 128B/轮无依赖早退扫描 + 重叠 64B 尾部，消除 Rust 标量尾部分支（52.1 GB/s） |
| **10 项新增小计** | **全量双架构** | **严格分派门控** | **`4,592 B / 5,352 B`** | **`1.02×–5.13×`** | 全部通过 `zero verify-leaf` + `zero lint` + 双架构 Guard-Page C 套件 + 0-ULP 校验 |

### 1.2 诚实拒绝的 10 项纯 Rust 更优候选（及 1 项既有审计）

`tests/linked.py` 强制要求 `kernels/` 中每一个 `.hex` 必须链接进发行版二进制，因此拒绝的候选均不残留在代码库中，并转化为同步落地的纯 Rust 架构红利：

| 候选名称 | 所属域 | Zerolang 实测 | 决策 | 原因与同步落地的纯 Rust 优化 |
| --- | --- | --- | --- | --- |
| `hist_add_aligned` | 原生直方图 | `0.83×–0.98×` | <span class="zm-badge zm-badge-rust">拒绝 · 保留 Rust</span> | LLVM 20 自动向量化为 16 路 NEON `fadd+fcmeq`（10.4 Gelem/s） |
| `hist_kahan_add` | 原生直方图 | `1.04×–1.08×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | 收益微弱；改为落地零克隆原地对齐 Kahan 快路径，驱动端到端 `sum(nhist)` 提速 **1.39×** |
| `vec_binop_f64` | PromQL | `0.71×–0.99×` | <span class="zm-badge zm-badge-rust">拒绝 · 保留 Rust</span> | 连续 `f64` 算术 LLVM 自向量化达 10.9 Gelem/s，且范围列本身为 stride-24 |
| `vec_clamp_f64` | PromQL | `3.49×–10.18×` | <span class="zm-badge zm-badge-info">替代 · 不入库</span> | 虽连续数组极快但需拷贝 `Point24`；已被零拷贝 `point24_clamp` 替代 |
| `point24_binop_aligned` | PromQL | `0.65×–0.96×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | 3 流 72B/elem 访存受限；落地纯 Rust 列式快路径消除每步 `HashMap` |
| `point24_mul_scalar` | PromQL | `0.80×–0.93×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | 标量加减乘已跑满内存带宽；仅拆分除法入库 `point24_div_scalar` |
| `point24_abs` | PromQL | `0.79×–0.95×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | LLVM 展开标量 `fabs` 达 8.3 Gelem/s；保留纯 Rust 列式快路径 |
| `xor_delta_encode` | 存储编解码 | `0.87×–1.03×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | 1..9B 变长位流串行打包无 SIMD 并行度；改为安全 `spare_capacity_mut` 提速 10%–24% |
| `otlp_numbers` | OTLP 写入 | `0.80×–0.95×` | <span class="zm-badge zm-badge-rust">拒绝 · 优化 Rust</span> | OTLP 原生小端 `fixed64` 且每点带属性；改为 `Batch::points` 预分配 + 空键缓存，吞吐破 70 万点/秒 |
| `postings_contains` | 倒排索引 | `0.70×–0.95×` | <span class="zm-badge zm-badge-rust">拒绝 · 保留 Rust</span> | LLVM 无分支 `csel` `O(log n)` 二分查找在 `n=96..128` 击败 `O(n)` NEON 线性扫描 |
| `key_equal`（既有） | 标签字典 | `1.25×–1.37×` | <span class="zm-badge zm-badge-info">审计 · 维持阈值</span> | 既有 `keydiff` 在 `64..=4096B` 变长池稳定胜出 glibc `memcmp`，`>= 4096B` 交回 Rust |

## 二、空闲 VM 三路 A/B/C 端到端 PromQL 与索引实测

为彻底消除并发噪声，三路对比在 **100% 空闲的 OrbStack Linux ARM64 虚拟机**上按 `A/B/C → B/C/A → C/A/B` 轮转交替执行，全程关闭查询缓存（`--no-query-cache`），数据集含 **57,200 条确定性时序**，并对全部 **206/206 次 HTTP JSON 响应**执行 SHA-256 逐字节校验（零误差）：

- **A（纯 Rust）**：`6aa602d --no-default-features`（含本轮全部纯 Rust 架构与列式范围优化，0 个 Zerolang 内核）
- **B（优化前 51 核）**：`7453c0f`（原有 51 个 Zerolang 叶函数基线）
- **C（优化后 61 核）**：`6aa602d`（默认发行构建，61 个 Zerolang 叶函数 + 纯 Rust 协同优化）

| 端到端无缓存查询 | 纯 Rust (A) P50 | 51 核 (B) P50 | 61 核 (C) P50 | C vs A | C vs B | C 4 并发 QPS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `max_over_time(高熵浮点[90m])` | `1.16 ms` | `0.38 ms` | **`0.34 ms`** | **3.41×** | 1.11× | 6,706.4 |
| `min_over_time(高熵浮点[90m])` | `1.18 ms` | `0.42 ms` | **`0.39 ms`** | **2.99×** | 1.07× | 6,910.9 |
| 原生直方图缩放 `hist * 2.5`（61 步） | `134.02 ms` | `79.96 ms` | **`71.54 ms`** | **1.87×** | 1.12× | 37.0 |
| `predict_linear(不规则列[15m], 3600)` | `10.34 ms` | `5.46 ms` | **`5.55 ms`** | **1.86×** | 0.98× | 209.2 |
| `deriv(高熵浮点[15m])`（61 步） | `9.60 ms` | `7.16 ms` | **`5.31 ms`** | **1.81×** | **1.35×** | 228.8 |
| 高基数 Small 正则并集（16 pod `=~`） | `0.41 ms` | `0.60 ms` | **`0.28 ms`** | **1.46×** | **2.13×** | 8,718.7 |
| 子查询 `stdvar_over_time([30m:15s])` | `34.89 ms` | `25.86 ms` | **`24.97 ms`** | **1.40×** | 1.04× | 124.9 |
| 子查询 `sum_over_time([30m:15s])` | `32.58 ms` | `25.08 ms` | **`23.56 ms`** | **1.38×** | 1.06× | 127.2 |
| 原生直方图聚合 `sum by(svc)(hist)` | `24.46 ms` | `32.21 ms` | **`23.11 ms`** | 1.06× | **1.39×** | 145.2 |
| `[列式] (sum_ot + avg_ot) / 1000` | `17.03 ms` | `452.09 ms` | **`20.37 ms`** | 0.84× | **22.20×** | 164.3 |
| `[列式] clamp(sum_ot[5m], 50k, 150k)` | `9.35 ms` | `128.21 ms` | **`11.52 ms`** | 0.81× | **11.13×** | 272.0 |
| `[列式] clamp(avg_ot[5m], 2k, 8k)` | `8.63 ms` | `125.80 ms` | **`12.04 ms`** | 0.72× | **10.45×** | 248.6 |
| `[列式] sum_ot[5m] / 1000.0` | `9.48 ms` | `109.22 ms` | **`11.04 ms`** | 0.86× | **9.89×** | 237.8 |
| **主套件 31 项全量几何均值** | — | — | — | **1.214×** | **1.112×** | **QPS 1.151× / 1.109×** |

### `profile-kernels` 实证调用归因（37 项独立内核触发）

在 `profile-kernels` 构建下，真实 HTTP 与存储路径共触发 **37 项独立 Zerolang 叶内核**，10 项新增内核全部有明确实证调用计数；运行时加 `--no-zerolang` 后全部归零且输出位级一致：

`hist_scale` (`72,000`) · `sample_ts_delta` (`50,500`) · `point24_clamp` (`6,000`) · `point24_div_scalar` (`6,000`) · `ts_delta_decode` (`5,600`) · `point24_extrema` (`3,000`) · `welford_var4` (`1,500`) · `ascii_scan` (`1,000`) · `postings_union` (`303`) · `postings_diff` (`3`)。

## 三、ZeroMetrics 0.6.0 vs VictoriaMetrics v1.159.0 查询对比

在统一 **1,005 万时间序列 / 2.35 亿样本** 数据集、OrbStack Linux ARM64（cgroup v2 硬配额 **8 vCPU / 16 GiB RAM / 0 Swap**）下的独立独占对照结果：

| 查询场景 | 引擎 | QPS | P50 (ms) | P99 (ms) | 匿名内存 | 对比结论 |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `range`（无缓存，8 并发，1,200 表达式） | VM v1.159.0 | 283.44 | 26.36 | 62.86 | 2.03 GiB | — |
| | **ZM 0.6.0** | **4,012.44** | **1.77** | **4.63** | **1.89 GiB** | **14.16× QPS · 13.58× 低 P99 · 省 7% 内存** |
| `high`（无缓存，8 并发，5 万序列聚合） | VM v1.159.0 | 9.22 | 861.55 | 1,005.89 | 2.15 GiB | — |
| | **ZM 0.6.0** | **379.10** | **19.88** | **68.51** | **1.75 GiB** | **41.12× QPS · 14.68× 低 P99 · 省 19% 内存** |
| `mixed`（1M sps 并发写 + 8 并发无缓存查） | VM v1.159.0 | 271.12 | 26.88 | 71.62 | 4.58 GiB | — |
| | **ZM 0.6.0** | **3,778.84** | **1.92** | **4.80** | **3.47 GiB** | **13.94× QPS · 14.92× 低 P99 · 省 24% 内存** |
| `dashboard`（开启缓存，50 面板每 10s 刷新） | VM v1.159.0 | 5.00 | 21.48 | 247.16 | 1.89 GiB | — |
| | **ZM 0.6.0** | **5.00** | **17.67** | **111.92** | **1.43 GiB** | **2.21× 低 P99 · 省 24% 内存** |

- **12 项扩展复杂 PromQL & 10M 标签元数据**：ZeroMetrics 0.6.0 实现 4 并发 QPS **12/12 全胜（1.05×–16.47×）**，单路 P50 11 胜 1 平（最高 `stddev_over_time` 聚合 **17.19×**；10,000 基数 `/label/pool/values` 仅 `0.66 ms` = **13.14×**）。
- **磁盘占用与回读审计**：默认热 LZ4 / 冷 Zstd 静态占盘 `1.1 GiB`（全段 Zstd `910 MiB`）对比 VM `1.3–1.4 GiB`（省 15%–35%）；2.35 亿点全量逐点回读审计 `14.96 s` vs `24.90 s`（快 **1.66×**）。
- **客观边界**：1,005 万序列冷重启至可查就绪，VM 按需延迟打开 SST 索引耗时 `0.27–0.53 s`，ZeroMetrics 默认启动时全量验签数据页 CRC 并恢复内存目录耗时 `1.17–1.30 s`。

## 四、完整 PDF 报告下载与在线预览

### 报告 1：ZeroMetrics 0.6.0 Zerolang SIMD 内核深度优化与性能评估报告（8 页）

<div class="zm-pdf-box">
  <div class="zm-pdf-toolbar">
    <div>
      <div class="zm-pdf-title">zerolang-optimization-report.pdf</div>
      <div class="zm-pdf-meta">61×2 静态验证内核全景 · 21 项候选门控矩阵 · 微基准曲线 · 空闲 VM 三路 E2E 与全链路验证（8 页）</div>
    </div>
    <div class="zm-pdf-actions">
      <a class="zm-btn zm-btn-primary" href="/zerometrics/reports/zerolang-optimization-report.pdf" download>下载 PDF</a>
      <a class="zm-btn zm-btn-secondary" href="/zerometrics/reports/zerolang-optimization-report.pdf" target="_blank" rel="noopener">新窗口打开</a>
    </div>
  </div>
  <iframe
    class="zm-pdf-frame"
    src="/zerometrics/reports/zerolang-optimization-report.pdf"
    title="ZeroMetrics 0.6.0 Zerolang SIMD 内核深度优化与性能评估报告"
  >
    您的浏览器不支持内嵌 PDF 预览，请点击上方“下载 PDF”或“新窗口打开”查看报告。
  </iframe>
</div>

### 报告 2：ZeroMetrics 0.6.0 vs VictoriaMetrics v1.159.0 查询性能对比报告（3 页）

<div class="zm-pdf-box">
  <div class="zm-pdf-toolbar">
    <div>
      <div class="zm-pdf-title">zm_vs_vm_query_comparison.pdf</div>
      <div class="zm-pdf-meta">1,005 万序列 / 2.35 亿样本 · 8 vCPU / 16 GiB cgroup v2 硬隔离 · 四大标准基准 + 12 项扩展查询（3 页）</div>
    </div>
    <div class="zm-pdf-actions">
      <a class="zm-btn zm-btn-primary" href="/zerometrics/reports/zm_vs_vm_query_comparison.pdf" download>下载 PDF</a>
      <a class="zm-btn zm-btn-secondary" href="/zerometrics/reports/zm_vs_vm_query_comparison.pdf" target="_blank" rel="noopener">新窗口打开</a>
    </div>
  </div>
  <iframe
    class="zm-pdf-frame"
    src="/zerometrics/reports/zm_vs_vm_query_comparison.pdf"
    title="ZeroMetrics 0.6.0 vs VictoriaMetrics v1.159.0 查询性能对比报告"
  >
    您的浏览器不支持内嵌 PDF 预览，请点击上方“下载 PDF”或“新窗口打开”查看报告。
  </iframe>
</div>
