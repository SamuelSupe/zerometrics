---
description: ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 全量裸机基准：v0.8.2 73×2（146）Zerolang SIMD A/B 实测（MIN2 编码 4.31×–5.15×、Kahan 直方图 2.08×–2.71×、ZeroAgent Graphite 1.55×–1.99× / Influx 1.27×–1.30× / PromText 1.20×、Welford 1.78×、极值 5.4 G/s、SCALED_DOD 1.60×），叠加 v0.8.1 13 类对抗压测与 ninedb-bench 15.46× 冷查 / 21.16× 热查 / 160/160 0-ULP 正确性。
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from '../.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 基线完整对比报告 · 9 页矢量图表',
    title: 'ZeroMetrics vs VictoriaMetrics v1.159.0 全量裸机 ninedb-bench 基线报告',
    desc: '三档规模（medium 68q / highcard-500k 92q / highcard-1.14m 92q）、252 条查询冷热明细、原生 io_uring 遥测与 Prometheus 3.17.0 0-ULP 核验（v0.8.0–v0.8.2 在此基线上进一步提速 15.9%–48.7%、完成 13 类对抗负载全面突破并将 Zerolang SIMD 扩展至 73×2 叶函数）。',
    url: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf'),
    enUrl: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf'),
    open: false,
  },
  {
    featured: false,
    tag: 'v0.7 基线 · 61×2 SIMD 专项评估 · 8 页',
    title: 'Zerolang SIMD 原生内核优化与性能评估（v0.7 61×2 基线）',
    desc: '覆盖 v0.7 基线 ARM64 与 x86_64 共 122 个静态验证 Zerolang 叶函数（每架构 61 个）的三组构建对照、微基准加速比与零特化回退验证；v0.8.2 已进一步扩展至 73×2 = 146 个叶函数，同步加速 ZeroMetrics 与 ZeroAgent。',
    url: withBase('/reports/zerolang-optimization-report.pdf'),
    enUrl: withBase('/reports/zerolang-optimization-report-en.pdf'),
    open: false,
  },
])
</script>

# ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics + vmagent 基准对比

本页汇总全栈四组同机裸机实测：**v0.8.2 73×2（146）Zerolang SIMD A/B 套件**（覆盖 `zm-storage`、`zm-agent` 与 `zm-promql` 5 大内核组，`41b6e3c` + `a1990e7`）、v0.8.2 延续的 **v0.8.1 13 类对抗型压测套件**（TSDB `W1–W7` + ZeroAgent `A1–A6`，`2263390` + `050e27c` / `d698e14` 对比 `v0.8.0 @ 197ae34` 与 `vmagent-prod v1.159.0`）、**TSDB 核心 `ninedb-bench` 三档 252 条查询**（vs **VictoriaMetrics v1.159.0** & **Prometheus 3.17.0** Oracle），以及 **4 秒断网容灾压测**。

- **v0.8.2 73×2 = 146 双架构静态验证 Zerolang SIMD 突破（新增 12×2 叶函数、12×2 = 24 护栏页 C 套件，0-ULP 比特级一致）**：
  - **首次同步加速 ZeroMetrics 与 ZeroAgent**：Group #1 `MIN2` 字节平面 SIMD 使 `MiniPageBuilder::finish` 提速 **`4.31×–5.15×`**（`458.8–541.6 M/s`）、`MiniPageView::decode` 提速 **`1.43×–2.15×`**（`362.7–760.9 M/s`）；Group #2 `ZeroAgent` SIMD 解析器使 **Graphite** 快 **`1.55×–1.99×`**（`783.1+ MiB/s`）、**InfluxDB** 快 **`1.27×–1.30×`**（`472.3 MiB/s`）、**PromText 50k** 快 **`1.20×`**（`9.48 → 7.92 ms`）、**OpenTSDB** 快 **`1.10×`**、**RW v1** 达 **`1.01×`**。
  - **列存编解码、PromQL SoA 与原生直方图**：Group #3 `SCALED_DOD` 编码快 **`1.13×–1.31×`**、解码快 **`1.10×–1.60×`**；Group #4 PromQL SoA 零拷贝 `dense_welford_finite` 快 **`1.78×`**（`1,650 → 925 µs`，端到端 `stddev` 较 v0.8.1 快 **`1.26×`**）、`accumulate_extrema`（`min`/`max`）快 **`1.24×–1.48×`**（`5.4 G/s`）、`dense_binop` 保持 **`1.00×–1.07×`** 零回退；Group #5 原生直方图 `hist_combine_kahan` 使 `HistAccumulator::add` 快 **`2.08×–2.71×`**（`sum`）与 **`1.41×–1.42×`**（`avg`），非补偿 `add`/`sub` 保持 **`1.00×`**。
- **v0.8.1 TSDB 7 类对抗负载全面突破（延续至 v0.8.2，`W1–W7`，0 超时、0 死锁、0 误报 OOM）**：
  - **高基数流式查询 0 误 OOM**：通过波次瞬态内存配额 RAII 退还与 Wave-1 自适应分波，消除默认 `256 MiB` 下 `W1`（33.3h 2,000 万点）与 `W4`（10k 原生直方图 60 步 `q99`/`frac`/`avg`）全部 4 例 HTTP 422 误报 OOM，峰值 RSS 同步下降 **43.6%–49.7%**。
  - **极端瓶颈成倍击穿**：`W6` 15% 乱序迟到写入提速 **`+26.2×`**（`0.13 → 3.41 M/s`，CPU 降 **13.2×**）、`W2` `/label/pod/values?limit=100` 热查提速 **`+17.0×`**（`6.11 → 0.36 ms`）、`W3` `stats=all` 提速 **`+46.7×`**（`406.9 → 8.7 ms`）、`W3` 30 万序列峰值 RSS 锐减 **`-80.3%`**（`1,113.37 → 219.03 MiB`，无死锁 `Blocks` singleflight 精确 `16× → 1×` 去重）、`W7` 独立元数据泳道 QPS 提速 **`3.81×`**（`label_pod_values` P50 **`+10.5×`**）。
- **v0.8.1 ZeroAgent 6 类负载全面反超 `vmagent-prod v1.159.0`（`A1–A6`，4 线程）**：
  - **Pull 抓取 CPU 全面反超**：扁平字节内存池 `FlatBatch` + `mimalloc` 使 Pull CPU 比 `vmagent` 低 **`2.53×–3.37×`**（`A1a` `0.32s` vs `0.81s`；`A1b` 400k@2s `0.78–0.81s` vs `2.63s`），同时 RW v2 Zstd 节省 **`11.2×–19.7×`** 跨机房线缆带宽。
  - **Multi-Protocol Push 与 RW 转发爆发**：RW v1→v1 达 **`34.58M s/s`**（较 v0.8.0 **`3.80×`**，CPU 较 `vmagent` 低 **1.64×**）、RW v2→v2 Zstd 达 **`37.90M s/s`**（**`5.01×`**）；**OTLP/HTTP**（`11.72M` vs `9.15M`，**+28%**）、**InfluxDB**（`11.80M` vs `11.46M`，**+3%**）、**OpenTSDB**（`10.94M` vs `7.14M`，**+53%**）吞吐全部反超 `vmagent`，且内存低 **`2.25×–2.75×`**。
  - **多租户与 2 万目标热重载**：100 租户分流峰值 RSS 从 `1,500 MiB` 降至 **`61.8 MiB`（`-24.3×`）**、吞吐 **`3.40×`**、P99 **`19.0×`**；20k Target `file_sd`/`http_sd` 热重载彻底消除 `STALE_NAN` 风暴（`active_after_reload` `0 → 2,523`），`/api/v1/targets` 快 **`5.1×`**。
- **TSDB `ninedb-bench` 与 0-ULP 正确性**：百万序列 `highcard-1.14m` 冷查 **`428.0 ms`**（**15.46×** vs VM）、无缓存热查 **`231.5 ms`**（**21.16×** vs VM）、默认缓存热查 **`66.6 ms`**（**53.6×** vs VM）、高基数占盘省 **40.4%–43.4%**，对实时 Prometheus 3.17.0 达成 **160/160 语义一致（0 实质偏差）**（VM 54 项偏差）。
- **客观边界同样透明**：详见[TSDB 客观边界](#vm-leads)与[采集代理客观边界](#vmagent-leads)。

<div class="report-cards" id="reports">
  <div v-for="report in reports" :key="report.url" class="report-card" :class="{ featured: report.featured }">
    <span class="report-card-tag">{{ report.tag }}</span>
    <h3>{{ report.title }}</h3>
    <p>{{ report.desc }}</p>
    <div class="report-card-actions">
      <a class="report-btn primary" :href="report.url" target="_blank" rel="noopener">在新窗口打开 PDF</a>
      <a class="report-btn secondary" :href="report.url" download>下载 PDF</a>
      <a class="report-btn secondary" :href="report.enUrl" target="_blank" rel="noopener">English PDF</a>
    </div>
  </div>
</div>

::: info 测试公平性与零特化声明
1. **严格零特化**：所有优化均为通用物理机制——无死锁 `Blocks` singleflight、多核 `decode_pool()`、波次 RAII 内存配额退还、批量写锁外迟到页探针、独立元数据并发泳道、`FlatBatch` 字节池与严格校验的 RW 透传（含微批合并与 RW v1/v2 语义对齐）。严禁针对任何指标名、标签名或查询模板硬编码特化。
2. **同机背靠背隔离**：OrbStack Linux（`ubuntu` ARM64，17 vCPU / 31.36 GiB RAM，原生 Linux 文件系统），关闭查询结果缓存以真实暴露热路径；每次冷查前真实重启并执行 `sync && echo 3 > /proc/sys/vm/drop_caches`。
3. **采集代理公平对照**：ZeroAgent 0.8.1 与 `vmagent-prod v1.159.0` 均严格锁定 4 线程（`TOKIO_WORKER_THREADS=4` / `GOMAXPROCS=4`、`queues=8`、`max_block_samples=10000`）在同机顺序独占 CPU 执行。
:::

## 交互式四套件对比（TSDB + v0.8.2 73×2 SIMD + W1–W7 + ZeroAgent） {#interactive}

点击下方切换 **TSDB · ninedb-bench vs VM**、**v0.8.2 · 73×2 Zerolang SIMD**、**TSDB · v0.8.1 W1–W7 压测** 或 **采集代理 · ZeroAgent 0.8.2 vs vmagent**，探索全量裸机实测数据。

<QueryBench :embedded="true" />

---

## 一、v0.8.2 73×2 Zerolang SIMD A/B 实测（5 大内核组，0-ULP 比特级一致） {#v082-simd}

**v0.8.2** 将静态验证双架构 [Zerolang](https://github.com/vercel-labs/zerolang) 原生内核从 `61×2 = 122` 扩展至 **`73×2 = 146` 个叶函数**（ARM64 `aarch64` 与 `x86_64` 各新增 12 个，配套 **`12×2 = 24` 个双架构护栏页 C 验证套件**），首次同步加速 **ZeroMetrics 与 ZeroAgent** 且全部保持 **0-ULP IEEE-754 比特级一致**。下表数据均在 OrbStack Linux `aarch64`（`--release --locked`，提交 `41b6e3c` + `a1990e7`）上实测 Zerolang **OFF**（`--no-default-features` / `--no-zerolang`）vs **ON** 所得。

### 1.1 Group #1（`MIN2` 字节平面 SIMD）与 Group #3（`SCALED_DOD` 编解码）— `zm-storage`

| 内核组与负载 | 操作 | Zerolang OFF | **Zerolang ON (v0.8.2)** | 实测提速 |
| --- | --- | ---: | ---: | ---: |
| **MIN2** `8,192×16` 抖动时间戳 | `MiniPageBuilder::finish` | 1,231.3 µs (106.5 M/s) | **285.7 µs (458.8 M/s)** | **4.31×** |
| **MIN2** `8,192×16` 规则时间戳 | `MiniPageBuilder::finish` | 1,269.6 µs (103.2 M/s) | **277.4 µs (472.5 M/s)** | **4.58×** |
| **MIN2** `1,024×64` 抖动时间戳 | `MiniPageBuilder::finish` | 645.5 µs (101.5 M/s) | **125.4 µs (522.5 M/s)** | **5.15×** |
| **MIN2** `1,024×64` 规则时间戳 | `MiniPageBuilder::finish` | 587.4 µs (111.6 M/s) | **121.0 µs (541.6 M/s)** | **4.85×** |
| **MIN2** `8,192×16` 抖动 / 规则 | `MiniPageView::decode` | 518.0 / 421.0 µs | **361.4 / 279.2 µs (362.7 / 469.5 M/s)** | **1.43× / 1.51×** |
| **MIN2** `1,024×64` 抖动 / 规则 | `MiniPageView::decode` | 218.5 / 174.6 µs | **101.4 / 86.1 µs (646.5 / 760.9 M/s)** | **2.15× / 2.03×** |
| **SCALED_DOD** `k=0` 整数 1 阶（1,024 点） | 编码 / 解码 | 4.67 / 6.97 µs | **3.57 / 4.36 µs (286.6 / 235.0 M/s)** | **1.31× / 1.60×** |
| **SCALED_DOD** `k=0` 整数 2 阶（1,024 点） | 编码 / 解码 | 4.17 / 4.92 µs | **3.59 / 4.38 µs (285.2 / 233.6 M/s)** | **1.16× / 1.12×** |
| **SCALED_DOD** `k=2` 小数 1 阶（1,024 点） | 编码 / 解码 | 4.50 / 4.98 µs | **3.79 / 4.51 µs (270.4 / 227.0 M/s)** | **1.19× / 1.10×** |
| **SCALED_DOD** `k=2` 小数 2 阶（1,024 点） | 编码 / 解码 | 4.15 / 4.97 µs | **3.68 / 4.32 µs (278.6 / 237.0 M/s)** | **1.13× / 1.15×** |

### 1.2 Group #2（`ZeroAgent` SIMD 解析器）、Group #4（`PromQL SoA 稠密`）与 Group #5（`原生直方图 Kahan`）

| 内核组与目标负载 | Zerolang OFF | **Zerolang ON (v0.8.2)** | 实测提速 | 工程实现说明 |
| --- | ---: | ---: | ---: | --- |
| **#2** `parse_graphite_lines`（1 万行） | 1.81 ms (504.7 MiB/s) | **1.17 ms (783.1+ MiB/s)** | **1.55×–1.99×** | `find_delim4`、`parse_u64_digits`、`zm_ascii` |
| **#2** `parse_influx_lines`（1 万行） | 3.09 ms (364.6 MiB/s) | **2.38 ms (472.3 MiB/s)** | **1.27×–1.30×** | `find_delim4`、`parse_u64_digits` |
| **#2** `parse_text_exposition`（5 万行） | 9.48 ms | **7.92 ms** | **1.20×** | 整包 SIMD UTF-8/分行 + 短词元内联 |
| **#2** `parse_opentsdb_telnet_line`（1 万行） | 2.72 ms (287.6 MiB/s) | **2.54 ms (307.8+ MiB/s)** | **1.10×** | `find_delim4` + `parse_u64_digits` |
| **#2** `decode_rw_v1_proto`（1 万样本） | 822 µs | **815 µs** | **1.01×** | `UTF8_SIMD_MIN_BYTES = 64`（短标签零回退） |
| **#4** `dense_welford_finite`（4,096×240） | 1,650 µs | **925 µs** | **1.78×** | 零拷贝有限值 Welford；端到端 `stddev` 较 v0.8.1 **1.26×** |
| **#4** `accumulate_extrema`（`min`/`max`，4k×240） | 220–270 µs | **180–183 µs（`5.4 G/s`）** | **1.24×–1.48×** | SoA 稠密极值（`5,379–5,427 M/s`，0-ULP） |
| **#4** `dense_binop`（`m*2.5+1`、`a/b`） | — | — | **1.00×–1.07×** | `DENSE_BINOP_FFI_MIN = 4_096`（零回退；`count(m*2.5+1)` **1.07×**） |
| **#5** `HistAccumulator::add`（`sum`，Kahan） | 270–391.3 µs | **130–144.5 µs（`2.21 G bkt/s`）** | **2.08×–2.71×** | 2,000 序列 × 160 桶 `hist_combine_kahan` |
| **#5** `HistAccumulator::add`（`avg`，Kahan） | 474–533.3 µs | **335–378.9 µs** | **1.41×–1.42×** | Kahan 补偿桶累加归约 |
| **#5** 非补偿 `FloatHistogram::add`/`sub` | 49.7 / 48.1 µs | **49.6 / 48.2 µs** | **1.00×** | 内联特化 `+=`/`-=` 融合零值检测（零 FFI 开销） |

::: info v0.8.2 零回退 FFI 阈值治理（`a1990e7`）
所有调用点均针对短输入做阈值保护：短标签与短词元内联扫描（`UTF8_SIMD_MIN_BYTES = 64`）、`dense_welford_finite` 直接零拷贝操作有限值缓冲区、`DENSE_BINOP_FFI_MIN = 4_096` 避免窄数组逐行 FFI，非补偿 `FloatHistogram::add`/`sub` 保持内联，确保 5 大内核组全面净增益、零回退。
:::

---

## 二、v0.8.1 13 类对抗型负载实测突破（`W1–W7` + `A1–A6`，延续至 v0.8.2） {#v081-13workloads}

在 `ninedb-bench` 之外，我们构建了覆盖真实生产极端瓶颈的 **13 类对抗型负载**（TSDB `W1–W7` 与 ZeroAgent `A1–A6`），在相同 OrbStack Linux 宿主机上对 **v0.8.0（`197ae34`）** 与 **v0.8.1（`2263390` + `050e27c` / `d698e14`）** 执行顺序独占 CPU 复测。

### 2.1 ZeroMetrics TSDB 0.8.1：`W1–W7` 实测对照（关闭查询缓存）

全部 7 类负载 **0 超时、0 死锁、0 误报 HTTP 422 OOM**（整套测试 1 分 36 秒全绿完成）：

| 负载 / 关键指标 | v0.8.0 (`197ae34`) | **v0.8.1 (`2263390`)** | 实测提升与归因 |
| --- | ---: | ---: | --- |
| **W1** 20M 点全 33.3h 范围查询（默认 `256 MiB`） | **HTTP 422 OOM** | **200 OK**：冷 `153.39 ms` / 热 **`17.44 ms`** / `stats=all` **`19.6 ms`** | **彻底根除 422 误报 OOM**（流式波次内存退还） |
| **W1** 查询峰值 RSS / `stats=all`（`avg_6h`） | 697.34 MiB / 37.0 ms | **393.23 MiB** / **3.6 ms** | **RSS -43.6%** · `stats=all` **快 10.2×** |
| **W2** 300k 换代 `label/pod/values?limit=100`（热 / 冷） | 6.11 / 7.68 ms | **0.36 / 2.63 ms** | **热查快 17.0× · 冷查快 2.9×**（流式提前截断） |
| **W2** `stats=all`（`instant` / `range`）& 峰值 RSS | 79.0 / 122.0 ms · 369.52 MiB | **3.7 / 6.5 ms** · **212.72 MiB** | **`stats=all` 快 21.5× / 18.8×** · **RSS -42.4%** |
| **W3** 300k 高基数正则与否定匹配 **峰值 RSS** | 1,113.37 MiB | **219.03 MiB** | **RSS 锐降 -80.3%（省 5.1×）**（无死锁 singleflight） |
| **W3** `stats=all`（`neg_ns` / `multibranch` / `50way` / `neg_pod`） | 406.9 / 172.1 / 144.7 / 441.1 ms | **8.7 / 6.2 / 6.4 / 20.9 ms** | **快 46.7× / 27.8× / 22.6× / 21.1×** |
| **W3** 冷查（`multibranch` / `50way_alt` / `neg_ns`） | 24.89 / 24.29 / 27.46 ms | **18.10 / 17.92 / 21.91 ms** | **快 1.38× / 1.36× / 1.25×**（消除 293×17 惊群） |
| **W4** 原生直方图 60 步 `q99`/`frac`/`avg`（默认 `256 MiB`） | **3 题全部 422 OOM** | **3 题全 200 OK**：热 **`102.79–116.08 ms`** | **根除 422 OOM** · **RSS `-49.7%`**（`643.4 → 323.5 MiB`） |
| **W4** `stats=all`（经典 `q99` 即时 / 60 步 / 原生 `q99`） | 89.5 / 135.9 / 52.2 ms | **6.8 / 13.7 / 19.2 ms** | **快 13.1× / 9.9× / 2.7×** |
| **W5** `topk(10)` 60 步（热 / 冷 / `stats=all`） | 14.74 / 18.00 / 81.5 ms | **10.15 / 11.12 / 9.8 ms** | **快 1.45× / 1.62× / 8.36×**（融合堆 + Wave-1 自适应） |
| **W5** `group_left` / `label_replace` 瞬时 & 峰值 RSS | 25.27 / 14.06 ms · 863.89 MiB | **21.12 / 11.71 ms** · **744.28 MiB** | **快 1.20× / 1.20×** · **RSS -13.8%** |
| **W6** **15% 乱序迟到写入**（吞吐 / 墙钟 / CPU） | 0.13 M/s · 58.82s · 53.6s | **3.41 M/s · 2.20s · 4.07s** | **吞吐提速 26.2× · CPU 降 13.2×** · **RSS -33.6%** |
| **W7** 15s 混合读写 **元数据泳道**（QPS / P50 / P99） | 60.25 qps · 22.24 / 123.68 ms | **229.52 qps · 3.50 / 47.26 ms** | **QPS 3.81× · P50 快 6.35× · P99 快 2.62×**（0 错） |
| **W7** 并发 `label/pod/values` / `query_exemplars` P50 | 36.15 / 43.19 ms | **3.44 / 16.09 ms** | **快 10.5× / 2.68×**（独立 `meta_queries` + Exemplar 索引） |

::: info TSDB v0.8.1 稳定性加固与权衡说明
- **并发死锁根除与多核扩展（`2263390` + `050e27c`）**：`Blocks` singleflight 严格执行先发布全部 `Leader` 再等待 `Wait`、禁用含等待波次的跨波次预占、隔离 `decode_pool()` 并扩展至 8 核以上；经 16 线程 Rayon × 10 轮冷查 327 页压测（`ZM_IO_ENGINE=uring` 与 `posix`）验证 0 死锁且冷页读精确 `16× → 1×` 去重。
- **客观权衡**：在大幅降低惰性解码峰值 RSS（W1 `-43.6%`、W3 `-80.3%`）下，少量无缓存热查 P50 略高于全驻留内存模式（如 W1 `avg_6h` `4.67` vs `2.62 ms`、W3 `multibranch` `6.90` vs `2.75 ms`）；W7 释放 3.81× 元数据并发后后台写入与读取分摊 CPU（`445.2k` vs `490.8k s/s`，全程 0 错误）。
:::

---

## 三、ZeroAgent 0.8.2 vs `vmagent-prod v1.159.0` 实测全景 {#zeroagent-bench}

在扁平字节池 `FlatBatch` + `mimalloc`、零 `prost` 流式编解码、严格语义对齐的 Remote Write 校验透传（含微批合并 `d698e14`）、全局多租户缓冲硬顶、分片 `StreamAggr`（含 SplitMix64 分位数蓄水池采样）与保留活跃目标的零风暴热重载之上，**v0.8.2** 叠加 **Zerolang SIMD 解析器**（Graphite `1.55×–1.99×`、Influx `1.27×–1.30×`、PromText `1.20×`、OpenTSDB `1.10×`，见[§1.2](#v082-simd)），在 **4 线程同机对照**中全面反超 `vmagent-prod v1.159.0`。

### 3.1 `A1–A6` 6 类采集与转发负载实测总表（4 线程）

| 负载 / 场景 | ZeroAgent 0.8.0 (`197ae34`) | **ZeroAgent 0.8.1 (`2263390`)** | `vmagent v1.159.0` | 实测结论（vs v0.8.0 / vs `vmagent`） |
| --- | ---: | ---: | ---: | --- |
| **独立二进制体积** | 11.52 MiB | **11.52 MiB** | 20.93 MiB | **比 `vmagent` 小 45%** |
| **A1a** Pull 100×500 (50k@1s) Raw `v1` CPU / RSS | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | **CPU 降 1.56×** · **比 `vmagent` 低 2.53×** |
| **A1a** Pull 100×500 Gzip `v1` CPU / RSS | 0.54s / 65.0 MiB | **0.53s / 39.6 MiB** | 0.80s / 74.5 MiB | **RSS -39%** · **比 `vmagent` CPU 低 1.51× / RSS 低 1.88×** |
| **A1b** Pull 200×2k (400k@2s) `v1` CPU / RSS | 2.19s / 142.7 MiB | **0.81s / 110.8 MiB** | 2.63s / 99.0 MiB | **CPU 降 2.70×** · **比 `vmagent` CPU 低 3.25×** |
| **A1b** Pull 200×2k (400k@2s) `v2` Zstd CPU / 带宽 | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | **比 `vmagent` CPU 低 3.37× · 省带宽 11.2×** |
| **A1c** Pull OpenMetrics + Exemplars `v1`/`v2` CPU | 0.52s / 1.05s | **0.35s / 0.38s** | — | **`v1` CPU 降 1.49× · `v2` CPU 降 2.76×** |
| **A2** Push **RW v1→v1** 吞吐 / CPU / RSS / P99 | 9.09M / 26.5s / 24.5M / 8.7ms | **34.58M / 12.9s / 29.4M / 5.3ms** | 39.74M / 21.2s / 35.6M / 4.0ms | **吞吐 3.80× · CPU 降 2.05×**（**CPU 较 `vmagent` 低 1.64×**） |
| **A2** Push **RW v1→v2 Zstd** 吞吐 / RSS / P99 | 8.37M / 23.1M / 10.4ms | **20.90M / 19.0M / 5.1ms** | — | **吞吐 2.50× · P99 快 2.04×** |
| **A2** Push **RW v2→v2 Zstd** 吞吐 / CPU / RSS / P99 | 7.57M / 27.9s / 22.8M / 9.4ms | **37.90M / 14.2s / 19.7M / 4.2ms** | — | **吞吐 5.01× · CPU 降 1.97× · P99 快 2.25×** |
| **A2** Push **OTLP/HTTP** 吞吐 / RSS / P99 | 2.75M / 56.4M / 15.5ms | **11.72M / 38.5M / 2.9ms** | 9.15M / 105.8M / 5.5ms | **4.26×** · **反超 `vmagent` +28% · RSS 低 2.75×** |
| **A2** Push **OTLP/gRPC** 吞吐 / RSS / P99 | 2.36M / 49.8M / 16.6ms | **4.56M / 37.8M / 6.9ms** | — | **吞吐 1.93× · P99 快 2.39×** |
| **A2** Push **InfluxDB** 吞吐 / RSS / P99 | 3.40M / 40.3M / 11.1ms | **11.80M / 38.3M / 2.9ms** | 11.46M / 86.3M / 5.3ms | **3.47×** · **反超 `vmagent` +3% · RSS 低 2.25×** |
| **A2** Push **OpenTSDB** 吞吐 / RSS / P99 | 3.02M / 37.8M / 8.4ms | **10.94M / 32.6M / 1.7ms** | 7.14M / 84.2M / 4.6ms | **3.62×** · **反超 `vmagent` +53% · RSS 低 2.58×** |
| **A2** Push **Graphite TCP** 吞吐 / RSS | 4.07M / 32.2M | **5.01M / 18.5M** | 11.24M / 65.9M | **+23% 吞吐 · -43% RSS**（**RSS 较 `vmagent` 低 3.56×**） |
| **A3** 20 规则 Relabel 吞吐 / P99 | 0.64M / 90.7ms | **1.85M / 31.8ms** | — | **吞吐 2.88× · P99 快 2.85×** |
| **A3** **100 租户分流** 吞吐 / RSS / P99 | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **吞吐 3.40× · RSS 降 24.3× · P99 快 19.0×** |
| **A3** 20 规则 + 100 租户 吞吐 / RSS / P99 | 0.47M / 589M / 288ms | **1.83M / 68.2M / 30.9ms** | — | **吞吐 3.94× · RSS 降 8.6× · P99 快 9.3×** |
| **A4** StreamAggr + Dedup（100k / 250k）CPU / RSS | 1.25s/261M · 3.45s/546M | **0.63s/119M · 2.22s/334M** | — | **CPU 降 1.98×/1.55× · RSS -54%/-39% · Max 4.1×** |
| **A5** 1→4 扇出（4 正常 / 3 OK+1 宕机）吞吐 | 3.72M / 4.10M | **8.60M / 8.52M** | — | **吞吐 2.31× / 2.08× · 0 队头阻塞（99.1% 保速）** |
| **A5** 500k 稳态队头隔离 P50 / P99 / CPU | 7.41 / 11.98ms / 8.18s | **0.94 / 2.88ms / 1.43s** | — | **P50 快 7.88× · P99 快 4.16× · CPU 降 5.72×** |
| **A6** 20k `file_sd` / `http_sd` `/targets` & 热重载 | 76.3 / 73.3ms · **`active=0`** | **14.8 / 14.3ms · `active=2,523`** | — | **`/targets` 快 5.1× · RSS -33%/-39% · 0 `STALE_NAN` 风暴** |

### 3.2 4 秒全断网缓冲恢复对照（@ 200k/s，合计 139.8 万样本）

| 测试项目 / 指标 | ZeroAgent (`RW v1 Snappy`) | ZeroAgent (`RW v2 Zstd`) | `vmagent-prod v1.159.0` | 对比结论 |
| --- | ---: | ---: | ---: | --- |
| **交付完整性** | **1.398M / 0 丢失** | **1.398M / 0 丢失** | 1.398M / 0 丢失 | 全员零丢失 |
| **断网期间峰值 RSS** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **ZeroAgent 低 4.1×–4.5×** |
| **磁盘缓冲占用** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **RW v2 Zstd 小 3.0×** |
| **恢复总排空时间** | **1.000s（净 `<1ms`）** | **1.000s（净 `<1ms`）** | 3.13s（净 `2.13s`） | **总排空快 3.1×，净排空近乎瞬时** |
| **50k/s Pull 线缆带宽 & 冷启动** | **5.77 B/s · 13.6 ms** | **0.87 B/s · 26.7 ms** | 17.27 B/s · 44.3 ms | **RW v2 Zstd 省 19.7× · 启动快 1.7×–3.3×** |

### 3.3 客观边界：ZeroAgent 0.8.2 vs `vmagent` 各自领先领域 {#vmagent-leads}

::: warning 采集代理客观边界说明（v0.8.2 更新）
- **`ZeroAgent 0.8.2` 决定性领先项**：
  1. **Pull 抓取 CPU 全面反超**：在 50k@1s（`0.32s` vs `0.81s`，低 **2.53×**）与 400k@2s（`0.78–0.81s` vs `2.63s`，低 **3.25×–3.37×**）中，CPU 消耗显著低于 `vmagent`。
  2. **多协议 Push 与 v0.8.2 Zerolang SIMD 解析**：OTLP/HTTP（**+28%**）、InfluxDB（**+3%**）与 OpenTSDB（**+53%**）吞吐领先 `vmagent`，同时内存低 **2.25×–2.75×**、P99 延迟低约 **2×**；RW v1→v1 CPU 亦比 `vmagent` 低 **1.64×**，RW v2→v2 Zstd 达 **37.90M s/s**；v0.8.2 再叠加 Zerolang SIMD 解析加速（Graphite **1.55×–1.99×**、Influx **1.27×–1.30×**、PromText **1.20×**、OpenTSDB **1.10×**）。
  3. **跨机房带宽与磁盘缓冲锐减**：RW v2 符号表 + Zstd 将 Pull 线缆流量压低 **11.2×–19.7×**（`0.87–1.85 B/s` vs `17.27–20.74 B/s`）、断网 `ZMSPOOL1` 体积小 **3.0×**、恢复净排空 **`<1 ms`**（总排空快 **3.1×**）。
  4. **极低内存与轻量二进制**：`11.52 MiB`（小 45%），100 租户仅 `61.8 MiB` RSS，20k Target 热重载 0 `STALE_NAN` 风暴。
- **`vmagent-prod v1.159.0` 仍保持领先的项**：
  1. **合成极限 RW v1→v1 峰值天花板**：`39.74M` vs ZeroAgent `34.58M s/s`（`vmagent` 高 ~15%，但 ZeroAgent 消耗低 1.64× CPU 与更低 RSS `29.4` vs `35.6 MiB`）。
  2. **Graphite TCP 原始吞吐（v0.8.1 4 线程基线）**：`11.24M` vs ZeroAgent `5.01M s/s`（ZeroAgent RSS 低 **3.56×**：`18.5` vs `65.9 MiB`，v0.8.2 已通过 Zerolang SIMD 将 `parse_graphite_lines` 加速 **1.55×–1.99×**）。
  3. **A1b 400k@2s Pull 峰值 RSS**：`99.0 MiB` vs ZeroAgent `110.8 MiB`（ZeroAgent CPU 低 **3.25×–3.37×**）。
:::

---

## 四、ZeroMetrics 0.8.2 TSDB vs VictoriaMetrics v1.159.0 全维度总表 {#scorecard}

下表整合 ZeroMetrics 在未修改三档 `ninedb-bench` 上对 **VictoriaMetrics v1.159.0** 的全量实测对照（`v0.8.x` 核心冷热延迟、P99、高基数存储与峰值 RSS 承接自 `490faf7` 通用化基线，并叠加 v0.8.1 `W1–W7` 稳定性加固与 v0.8.2 `73×2` Zerolang SIMD 内核；**加粗数值**表示 ZM 与 VM 对照领先方）：

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **Cold Total（ms）** | **280.6**（-16.3% vs v0.7）vs 847.4（**3.02×**） | **389.3** vs 3,183.3（**8.18×**） | **428.0**（-15.9% vs v0.7）vs 6,617.7（**15.46×**） |
| **Cold P99（ms）** | **26.2**（-45.0% vs v0.7）vs 54.0（**2.06×**） | **92.7** vs 507.1（**5.47×**） | **Q86 42.1 ms**（-48.7% vs v0.7）vs VM P99 1,334.4 |
| **NoCache-Warm Total（ms）** | **53.4** vs 487.9（**9.14×**） | **149.7** vs 1,981.7（**13.24×**） | **231.5**（-20.0% vs v0.7）vs 4,898.9（**21.16×**） |
| **Cached-Warm Total（ms）** | **23.8** vs 198.9（**8.35×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **静态占盘（B/样本）** | 1.921 vs **1.725** | **2.106** vs 3.720（**-43.4%**） | **3.91** vs 6.556（**-40.4%**） |
| **无缓存热查峰值 RSS（MiB）** | 681.1 vs **261.4** | 989.5 vs **783.3** | **1,028.8**（-117.4 vs v0.7）vs 1,484.0（**-30.7%**） |
| **写入峰值 RSS（MiB）** | 911.4 vs **818.3** | **1,159.8** vs 1,352.3 | **1,366.4** vs 1,847.3（**-26.0%**） |
| **Cold `syscr` 读系统调用** | **54** vs 2,232（**-97.6%**） | **134** vs 3,340（**-96.0%**） | **131** vs 3,007（**-95.6%**） |
| **落盘文件数** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 实质偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 未跑 Prometheus |
| **Prometheus 3.17.0 参考基线** | 写入 `2.46M/s` · 占盘 `13.41 B/s` · Cold `3,426.8 ms` | 写入 `2.35M/s` · 占盘 `17.12 B/s` · Cold `6,086.3 ms` | — |

## 五、`v0.6.0 → v0.7.0 → v0.8.0 → v0.8.1 → v0.8.2` 持续演进 {#evolution}

在相同 `ninedb-bench` 三档基准、13 类对抗型负载及 Zerolang SIMD 基准上，ZeroMetrics 持续实现代际跃升：

| 规模 / 负载 | 指标 | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | ZeroMetrics 0.8.0 | ZeroMetrics 0.8.1 | **ZeroMetrics 0.8.2** |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `medium` | Cold / NoCache-Warm（ms） | 1,069.9 / 588.9 | 335.4 / 56.1 | 280.6 / 53.4 | 280.6 / 53.4 | **280.6 / 53.4**（**3.81× / 11.03×** vs 0.6） |
| `highcard-500k` | Cold / NoCache-Warm（ms） | 3,553.6 / 2,862.5 | 389.3 / 149.7 | 389.3 / 149.7 | 389.3 / 149.7 | **389.3 / 149.7**（占盘 **2.106 B/s**，-43.4% vs VM） |
| `highcard-1.14m` | Cold / NoCache-Warm（ms） | 7,144.7 / 6,653.3 | 508.9 / 289.5 | 428.0 / 231.5 | 428.0 / 231.5 | **428.0 / 231.5**（**16.69× / 28.74×** vs 0.6） |
| `highcard-1.14m` | 峰值 RSS / `Q86` 尾查询 | 3,507.7 MiB / — | 1,146.2 MiB / 82.1 ms | 1,028.8 MiB / 42.1 ms | 1,028.8 MiB / 42.1 ms | **1,028.8 MiB / 42.1 ms**（较 VM 低 30.7%） |
| **对抗压测** | `W6` 迟到写 / `W3` RSS / `stats=all` | — | — | 0.13 M/s · 1,113 MiB · 406.9 ms | 3.41 M/s · 219 MiB · 8.7 ms | **3.41 M/s（+26.2×）· 219 MiB（-80.3%）· 8.7 ms（+46.7×）· 0 OOM** |
| **ZeroAgent** | RW v1 / RW v2 / 100 租户 RSS | — | — | 9.09M / 7.57M · 1,500 MiB | 34.58M / 37.90M · 61.8 MiB | **34.58M / 37.90M s/s · 61.8 MiB + SIMD 解析（Graphite 1.99×）** |
| **Zerolang SIMD** | 双架构静态验证叶函数 / 代表提速 | — | 61×2（122） | 61×2（122） | 61×2（122） | **73×2（146）· MIN2 5.15× · Kahan 直方图 2.71× · Welford 1.78×** |

详见[v0.8.2 架构演进与工程验证](./docs/vs-victoriametrics.md)。

## 六、分查询类别与 Spotlight 剖析 {#per-category}

ZeroMetrics 在 `medium` 全部 **13/13** 类别及 `highcard-500k`、`highcard-1.14m` 全部 **17/17** 类别的冷查、无缓存热查与缓存热查汇总耗时中全部领先：

### 代表性 Spotlight 查询（`highcard-1.14m`） {#spotlight}

| ID | 类别 | PromQL / API 表达式 | ZM Cold | VM Cold | Cold 比 | ZM Unc-W | VM Unc-W | Unc-W 比 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Q18` | `mid_card_rollup` | `sum by (region) (rate(http_request_errors_total[5m]))` | 0.76 ms | 3.40 ms | **4.46×** | 0.31 ms | 1.47 ms | **4.74×** |
| `Q31` | `histogram_quantile` | `histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))` | 8.94 ms | 26.05 ms | **2.91×** | 0.97 ms | 8.23 ms | **8.50×** |
| `Q47` | `subquery_sparse` | `max_over_time(sum by (service) (rate(http_requests_total[5m]))[30m:1m])` | 4.30 ms | 10.71 ms | **2.49×** | 0.56 ms | 3.67 ms | **6.55×** |
| `Q58` | `binary_joins` | `sum by (team, node) (rate(http_requests_total{status="500"}[5m]) * on(pod, service) group_left(team, node) kube_pod_info)` | 1.57 ms | 8.93 ms | **5.69×** | 1.54 ms | 3.58 ms | **2.33×** |
| `Q64` | `window_stats` | `avg by (region) (stddev_over_time(node_memory_bytes[1h]))` | 2.03 ms | 4.57 ms | **2.25×** | 1.49 ms | **0.70 ms** | 0.47× |
| `Q71` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{pod_id=~".*deadbeef.*"}[5m]))` | 1.30 ms | 32.16 ms | **24.70×** | 0.15 ms | 0.24 ms | **1.63×** |
| `Q75` | `uhc_wide_aggr` | `sum by (region) (rate(edge_requests_total[5m]))` | 58.89 ms | 704.52 ms | **11.96×** | 9.03 ms | 300.47 ms | **33.27×** |
| `Q83` | `uhc_ephemeral` | `max by (namespace) (ephemeral_job_duration_seconds)` | 41.91 ms | 810.61 ms | **19.34×** | 41.97 ms | 806.65 ms | **19.22×** |
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))`（**v0.8.x**） | **42.10 ms** | 753.37 ms | **17.89×** | — | 813.67 ms | v0.8 -48.7% |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |

::: details 展开查看 `highcard-1.14m` 完整 17 类别明细（17/17 领先，92 查询）

| 查询类别 | 题数 | ZM Cold (ms) | VM Cold (ms) | Cold 提速 | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W 提速 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.84 | 17.68 | **3.65×** | 0.63 | 0.87 | **1.37×** |
| `low_card_aggr` | 6 | 3.19 | 11.41 | **3.58×** | 0.57 | 2.25 | **3.95×** |
| `mid_card_rollup` | 6 | 8.10 | 42.66 | **5.27×** | 2.68 | 15.84 | **5.90×** |
| `high_card_selective` | 6 | 4.33 | 23.23 | **5.36×** | 0.62 | 1.04 | **1.68×** |
| `high_card_fanout` | 6 | 13.38 | 91.22 | **6.82×** | 6.56 | 52.93 | **8.07×** |
| `histogram_quantile` | 6 | 16.47 | 70.53 | **4.28×** | 5.81 | 34.21 | **5.89×** |
| `high_churn` | 5 | 5.34 | 41.14 | **7.70×** | 1.65 | 8.47 | **5.13×** |
| `binary_joins` | 7 | 20.27 | 98.87 | **4.88×** | 7.59 | 37.83 | **4.99×** |
| `subquery_sparse` | 5 | 6.49 | 47.45 | **7.32×** | 1.45 | 9.02 | **6.20×** |
| `metadata` | 5 | 1.77 | 6.95 | **3.93×** | 0.76 | 1.45 | **1.91×** |
| `nested_aggr` | 2 | 4.76 | 21.13 | **4.44×** | 1.43 | 7.82 | **5.46×** |
| `window_stats` | 5 | 8.66 | 27.30 | **3.15×** | 2.25 | 5.99 | **2.67×** |
| `set_transform` | 3 | 6.66 | 36.61 | **5.50×** | 1.73 | 9.47 | **5.47×** |
| `uhc_regex_neg` | 6 | 32.92 | 218.91 | **6.65×** | 4.46 | 22.91 | **5.14×** |
| `uhc_wide_aggr` | 6 | 126.61 | 1,420.80 | **11.22×** | 69.08 | 1,015.09 | **14.69×** |
| `uhc_ephemeral` | 6 | 242.39 | 4,296.30 | **17.72×** | 180.11 | 3,574.43 | **19.85×** |
| `uhc_metadata` | 6 | 2.78 | 145.53 | **52.43×** | 2.07 | 99.29 | **48.01×** |

:::

## 七、客观边界：VictoriaMetrics 领先项 {#vm-leads}

::: warning VictoriaMetrics v1.159.0 在 TSDB 测试中的真实领先领域
1. **`medium` 静态存储体积更小**：VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)`（VM 少 `10.2%`）。进入 50 万与 114 万高基数后，ZM 反超节省 **43.4%** 与 **40.4%**。
2. **中低基数查询峰值 RSS 更低**：
   - `medium`：无缓存热查 RSS VM `261.4` vs ZM `681.1 MiB`；写入 RSS VM `818.3` vs ZM `911.4 MiB`。
   - `highcard-500k`：无缓存热查 RSS VM `783.3` vs ZM `989.5 MiB`（写入 RSS 则 ZM 更低：`1,159.8` vs `1,352.3 MiB`）。
   - **交叉点**：在 `highcard-1.14m` 百万序列规模，ZM 无缓存热查峰值 RSS 降至 **`1,028.8 MiB`**（比 VM `1,484.0 MiB` 低 **30.7%**）；且在 v0.8.1 对抗压测中，300k 序列查询峰值 RSS 进一步压降至 **`219.03 MiB`**（`-80.3%`）。
3. **`highcard-500k` Flush + Compact 略快**：VM `1.70 s` vs ZM `1.77 s`（`medium` 与 `1.14m` 均为 ZM 更快）。
4. **`highcard-1.14m` 冷重启 `WaitReady` P50 略快**：VM `103.8 ms` vs ZM `133.2 ms`（`medium` 与 `500k` 为 ZM 略快）。
5. **极少数单查询（Cold 5/252 题、Unc-W 12/252 题）**：多为 `0.03–0.10 ms` 极短点查及 `1.14m` `Q64`（Unc-W `0.70` vs `1.49 ms`）。
:::

## 八、Prometheus 3.17.0 Oracle 0-ULP 正确性对比 {#oracle}

`ninedb-bench` 在 `medium`（68q）与 `highcard-500k`（92q）上运行实时 **Prometheus 3.17.0** 作为黄金 Oracle 逐点比对：

| 规模（题数） | 引擎 | 逐点精确一致 | 非确定性并列 / `limit` 序 | 语义一致总计 | **实质数值 / 语义偏差** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium`（68q） | **ZeroMetrics 0.8.2** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k`（92q） | **ZeroMetrics 0.8.2** | **88 / 92** | 4（`Q86` topk 并列，`Q87–89` `limit=1000`） | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **合计（160q）** | **ZeroMetrics 0.8.2** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics 的 54 项实质偏差由 **24 项数值偏差**、**16 项时间戳网格对齐偏差**、**10 项返回点数偏差**、**3 项缺失序列**与 **1 项语义差异**组成；ZeroMetrics 保持 **0 项实质偏差**，同时在独立兼容套件通过 `2,977` 项官方语料、`660/660` 上游合规测试与 `681/681` 实时差分。

## 九、原生 Linux `io_uring` 与 73×2 Zerolang SIMD 内核 {#io-uring}

ZeroMetrics 0.8.2 与 ZeroAgent 0.8.2 在 Linux 上均默认启用纯 `libc` 原生 `io_uring`（零外部 crate 依赖，`fallbacks = 0`），冷查 `syscr` 系统调用较 VictoriaMetrics 减少 **95.6%–97.6%**，落盘文件恒定精简为 **11 文件**（vs VM `104–114` 文件）。同时 ARM64（`aarch64`）与 `x86_64` 双架构均默认启用 **73 个**静态验证 [zerolang](https://github.com/vercel-labs/zerolang) 原生叶函数（共 **146 个**，较 v0.8.1 新增 12×2 个，配套 **12×2 = 24 个护栏页 C 套件**），同步加速 **ZeroMetrics 与 ZeroAgent**，可用 `--no-zerolang` 一键对照纯 Rust 0-ULP 回退路径。

## 在线预览完整 PDF 报告 {#preview}

<div v-for="report in reports" :key="report.url + '-preview'" style="margin-bottom: 18px;">
  <p><strong>{{ report.title }}</strong>（{{ report.tag }}） · <a :href="report.url" target="_blank" rel="noopener">新窗口打开</a> · <a :href="report.url" download>下载 PDF</a> · <a :href="report.enUrl" target="_blank" rel="noopener">English PDF</a></p>
  <details class="details custom-block" @toggle="report.open = $event.target.open">
    <summary>展开在线预览</summary>
    <iframe v-if="report.open" :title="report.title" :src="report.url" loading="lazy" style="display:block;width:100%;height:min(74vh,780px);border:0;margin-top:10px;border-radius:6px"></iframe>
  </details>
</div>

## 可复现环境与验证命令 {#reproduce}

- **硬件与系统**：OrbStack Linux（`ubuntu`，aarch64，17 vCPU，31.36 GiB RAM，原生 Linux 文件系统）。
- **软件版本**：ZeroMetrics `0.8.2` & ZeroAgent `0.8.2`（v0.8.2 SIMD `41b6e3c` + `a1990e7`；v0.8.1 `W1–W7`/`A1–A6` 基线 `2263390` + `050e27c` / `d698e14`）、VictoriaMetrics & `vmagent-prod` `v1.159.0`、Prometheus `3.17.0`。

```bash
# 1. 在 OrbStack Linux 内构建 v0.8.2 全部组件（含 zeroagent）
make tools
make build-all

# 2. 静态检查、73x2 双架构内核（12x2 护栏页 C 套件）、单元/属性/黄金升级测试、崩溃恢复与 Prometheus 3.17 兼容性
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat
```
