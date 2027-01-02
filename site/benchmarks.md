---
description: ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 对比 VictoriaMetrics v1.159.0 + vmagent v1.159.0 的全量裸机实测：TSDB 15.46× 冷查 / 21.16× 热查 / 53.6× 缓存与 160/160 0-ULP 正确性，ZeroAgent 11.52 MiB / 19.7× 省带宽 / 1.9×–4.5× 低内存 / 0 丢失瞬间排空。
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from './.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 基线完整对比报告 · 9 页矢量图表',
    title: 'ZeroMetrics vs VictoriaMetrics v1.159.0 全量裸机 ninedb-bench 基线报告',
    desc: '三档规模（medium 68q / highcard-500k 92q / highcard-1.14m 92q）、252 条查询冷热明细、原生 io_uring 遥测与 Prometheus 3.17.0 0-ULP 核验（v0.8.0 在此基线上进一步提速 15.9%–48.7%）。',
    url: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf'),
    enUrl: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf'),
    open: false,
  },
  {
    featured: false,
    tag: 'SIMD 专项评估 · 8 页',
    title: 'Zerolang SIMD 原生内核优化与性能评估',
    desc: 'ARM64 与 x86_64 共 122 个静态验证 Zerolang 叶函数（每架构 61 个）的三组构建对照、微基准加速比与零特化回退验证。',
    url: withBase('/reports/zerolang-optimization-report.pdf'),
    enUrl: withBase('/reports/zerolang-optimization-report-en.pdf'),
    open: false,
  },
])
</script>

# ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 vs VictoriaMetrics + vmagent 基准对比

本页汇总全栈两组同机裸机背靠背实测：**TSDB 核心**（**ZeroMetrics 0.8.0** `490faf7` vs **VictoriaMetrics v1.159.0**，未修改 `ninedb-bench` 三档 252 条查询）与 **边缘采集代理**（**ZeroAgent 0.8.0** `a95e0e1` vs **vmagent-prod v1.159.0**，4 线程 Pull / Push / 4 秒断网三项压测）。

- **TSDB 查询与内存再跃升（v0.8.0 `490faf7`）**：百万序列 `highcard-1.14m` 冷查 **`428.0 ms`**（较 v0.7 再降 15.9%，**15.46×** vs VM）、无缓存热查 **`231.5 ms`**（再降 20.0%，**21.16×** vs VM）、默认缓存热查 **`66.6 ms`**（**53.6×** vs VM）、`Q86` 降至 **`42.1 ms`**（-48.7%），无缓存热查峰值 RSS 降至 **`1,028.8 MiB`**（-117.4 MiB，较 VM 低 **30.7%**）；`medium` 冷查 **`280.6 ms`**（-16.3%，**3.02×** vs VM）、冷查 P99 **`26.2 ms`**（-45.0%）、无缓存热查 **`53.4 ms`**（**9.14×** vs VM）。
- **TSDB 高基数存储与 0-ULP 正确性**：500k 与 1.14M 静态占盘分别比 VM 节省 **43.4%**（`2.106 B/s`）与 **40.4%**（`3.91 B/s`）；对实时 Prometheus 3.17.0 逐点核验达成 **160/160 语义一致（0 实质偏差）**，同期 VM 存在 **54 项实质偏差**。
- **ZeroAgent 0.8.0 vs `vmagent-prod v1.159.0`（`a95e0e1`，4 线程）**：独立二进制 **`11.52 MiB`** vs `20.93 MiB`（**-45%**）；三项压测峰值 RSS 低 **1.9×–4.5×**（`19.77–52.96 MiB` vs `86.68–123.93 MiB`）；RW v2 + Zstd 使 Pull 传输带宽低 **19.7×**（`0.87` vs `17.27 B/s`）、Push 出口带宽低 **2.75×**（`7.05` vs `19.36 B/s`）、断网磁盘缓冲小 **3.0×**（`5.85` vs `17.30 MiB`）；4 秒断网 @ 200k/s 交付 **139.8 万样本 / 0 丢失**，总排空 **`1.000s`（净 `<1ms`）** 比 `vmagent` `3.13s`（净 `2.13s`）快 **3.1×**。
- **客观边界同样透明**：VictoriaMetrics 在 `medium` 静态存储与中低基数查询 RSS 占优，`vmagent` 在 Bench 1/3 的进程 CPU 耗时与 Bench 2 的合成极限 Push 吞吐上限占优；详见[TSDB 客观边界](#vm-leads)与[采集代理客观边界](#vmagent-leads)。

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
1. **严格零特化**：TSDB 完全沿用上游未修改 `ninedb-bench`（68/92 条标准查询与实时 Prometheus 3.17.0 Oracle）；ZeroMetrics 0.8.0（`490faf7`）将全部 4 类存储/查询启发式泛化为通用物理自适应机制（核心感知 `io_uring` 预取波次、L0 老化压实、64 点 512 B 字节预算 `MIN2` 页与粗分层聚类）。
2. **同机背靠背隔离**：OrbStack Linux（`ubuntu` ARM64，17 vCPU / 31.36 GiB RAM，原生 Linux 文件系统），每次仅运行一个被测进程；每次冷查前真实重启并执行 `sync && echo 3 > /proc/sys/vm/drop_caches`。
3. **采集代理公平对照**：ZeroAgent 0.8.0（`a95e0e1`）与 `vmagent-prod v1.159.0` 均限定 4 线程在同机背靠背执行相同 Pull / Push / 4s 断网负载，同时披露 RW v1 Snappy 与 RW v2 Zstd 两组完整读数。
:::

## 交互式双套件对比（TSDB + ZeroAgent） {#interactive}

点击下方切换 **TSDB（ZeroMetrics 0.8.0 vs VictoriaMetrics）** 或 **采集代理（ZeroAgent 0.8.0 vs vmagent）**，并切换不同基数规模或压测场景查看实测数据。

<QueryBench :embedded="true" />

---

## 一、ZeroAgent 0.8.0 vs `vmagent-prod v1.159.0` 实测全景 {#zeroagent-bench}

在同机 4 线程环境下，对 **ZeroAgent 0.8.0**（`a95e0e1`，分别测试 **RW v1 Snappy** 与 **RW v2 Zstd** 两种传输编码）与 **vmagent-prod v1.159.0** 进行全链路采集、高并发推送与断网容灾三项实测。

### 1.1 二进制体积与三项压测总表

| 测试项目 / 指标 | ZeroAgent 0.8 (`RW v1 Snappy`) | ZeroAgent 0.8 (`RW v2 Zstd`) | `vmagent-prod v1.159.0` | 对比结论 |
| --- | ---: | ---: | ---: | --- |
| **独立二进制体积** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | **ZeroAgent 小 45%** |
| **Bench 1 (50k/s Pull) 稳态吞吐** | **50,712 s/s** | 50,493 s/s | 50,686 s/s | 三者均满速达标 |
| **Bench 1 (50k/s Pull) 峰值 RSS** | **46.35 MiB** | **52.96 MiB** | 86.68 MiB | **ZeroAgent 低 39%–47%（最高 1.87×）** |
| **Bench 1 (50k/s Pull) 启动 WaitReady** | **13.6 ms** | **26.7 ms** | 44.3 ms | **ZeroAgent 快 1.7×–3.3×** |
| **Bench 1 (50k/s Pull) 网络线缆带宽** | **5.77 B/s** | **0.87 B/s** | 17.27 B/s | **RW v2 Zstd 低 19.7×**（RW v1 低 3.0×） |
| **Bench 1 (50k/s Pull) 进程 CPU** | 2.23 s | 2.28 s | **1.10 s** | `vmagent` CPU 低 2.0× |
| **Bench 2 (Push 16c×2k) 峰值吞吐** | 5.81M s/s | 5.69M s/s | **10.04M s/s** | `vmagent` 极限 Push 吞吐高 1.73× |
| **Bench 2 (Push 16c×2k) 峰值 RSS** | **33.25 MiB** | **28.00 MiB** | 123.93 MiB | **ZeroAgent 低 3.7×–4.4×** |
| **Bench 2 (Push 16c×2k) 出口带宽** | 19.43 B/s | **7.05 B/s** | 19.36 B/s | **RW v2 Zstd 低 2.75×** |
| **Bench 3 (4s 断网 @ 200k/s) 交付完整性** | **1.398M / 0 丢失** | **1.398M / 0 丢失** | 1.398M / 0 丢失 | 全员零丢失 |
| **Bench 3 (4s 断网) 峰值 RSS** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **ZeroAgent 低 4.1×–4.5×** |
| **Bench 3 (4s 断网) 磁盘缓冲体积** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **RW v2 Zstd 小 3.0×** |
| **Bench 3 (4s 断网) 恢复总排空时间** | **1.000s（净 `<1ms`）** | **1.000s（净 `<1ms`）** | 3.13s（净 `2.13s`） | **总排空快 3.1×，净排空近乎瞬时** |
| **Bench 3 (4s 断网) 进程 CPU** | 1.53 s | 1.59 s | **1.05 s** | `vmagent` CPU 低 1.5× |

### 1.2 客观边界：ZeroAgent vs `vmagent` 各自领先领域 {#vmagent-leads}

::: warning 采集代理客观边界说明
- **`vmagent-prod v1.159.0` 领先项**：
  1. **进程 CPU 耗时更低**：在 Bench 1（50k/s Pull，`1.10s` vs ZeroAgent `2.23–2.28s`）与 Bench 3（4s 断网，`1.05s` vs ZeroAgent `1.53–1.59s`）中，`vmagent` 消耗更少的累计 CPU 时间。
  2. **合成极限 Push 吞吐上限更高**：在 Bench 2（16 并发 × 2,000 样本/批饱和推送）中，`vmagent` 峰值达 `10.04M samples/s`，高于 ZeroAgent 的 `5.81M`（RW v1 Snappy）/ `5.69M samples/s`（RW v2 Zstd）。
- **`ZeroAgent 0.8.0` 决定性领先项**：
  1. **跨机房带宽与磁盘缓冲成本锐减**：RW v2 符号表去重 + Zstd 将 Pull 线缆字节压低 **19.7×**（`0.87` vs `17.27 B/s`）、Push 出口压低 **2.75×**、断网 `ZMSPOOL1` 磁盘占用压低 **3.0×**。
  2. **内存占用低 1.9×–4.5× 且无 GC 尖刺**：全场景 RSS 稳定在 `19.77–52.96 MiB`（`vmagent` `86.68–123.93 MiB`），特别适合高密度 DaemonSet 与小内存边缘网关。
  3. **断网恢复近乎瞬间排空**：后端恢复后 1.000s 统计周期内净排空耗时 **`<1 ms`**（总耗时比 `vmagent` `3.13s` / 净 `2.13s` 快 **3.1×**），且全程 `1.398M / 0` 丢失。
  4. **独立轻量二进制**：`11.52 MiB`（比 `vmagent` 小 45%），冷启动 `13.6–26.7 ms`。
:::

---

## 二、ZeroMetrics 0.8.0 TSDB vs VictoriaMetrics v1.159.0 全维度总表 {#scorecard}

下表整合 **ZeroMetrics 0.8.0（`490faf7`）** 最新实测成果与 **VictoriaMetrics v1.159.0** 同机 `ninedb-bench` 对照（其中 `medium` / `highcard-500k` / `highcard-1.14m` 的 v0.8.0 核心冷热延迟、P99、高基数存储与峰值 RSS 均取自 `490faf7` 实测，并标注较 v0.7.0 的进一步演进；**加粗数值**表示 ZM 与 VM 对照领先方）：

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **Cold Total（ms，v0.8.0）** | **280.6**（-16.3% vs v0.7）vs 847.4（**3.02×**） | **389.3** vs 3,183.3（**8.18×**） | **428.0**（-15.9% vs v0.7）vs 6,617.7（**15.46×**） |
| **Cold P99（ms，v0.8.0）** | **26.2**（-45.0% vs v0.7）vs 54.0（**2.06×**） | **92.7** vs 507.1（**5.47×**） | **Q86 42.1 ms**（-48.7% vs v0.7）vs VM P99 1,334.4 |
| **NoCache-Warm Total（ms，v0.8.0）** | **53.4** vs 487.9（**9.14×**） | **149.7** vs 1,981.7（**13.24×**） | **231.5**（-20.0% vs v0.7）vs 4,898.9（**21.16×**） |
| **Cached-Warm Total（ms）** | **23.8** vs 198.9（**8.35×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **静态占盘（B/样本）** | 1.921 vs **1.725** | **2.106** vs 3.720（**-43.4%**） | **3.91** vs 6.556（**-40.4%**） |
| **无缓存热查峰值 RSS（MiB，v0.8.0）** | 681.1 vs **261.4** | 989.5 vs **783.3** | **1,028.8**（-117.4 vs v0.7）vs 1,484.0（**-30.7%**） |
| **写入峰值 RSS（MiB）** | 911.4 vs **818.3** | **1,159.8** vs 1,352.3 | **1,366.4** vs 1,847.3（**-26.0%**） |
| **Cold `syscr` 读系统调用** | **54** vs 2,232（**-97.6%**） | **134** vs 3,340（**-96.0%**） | **131** vs 3,007（**-95.6%**） |
| **落盘文件数** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 实质偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 未跑 Prometheus |
| **Prometheus 3.17.0 参考基线** | 写入 `2.46M/s` · 占盘 `13.41 B/s` · Cold `3,426.8 ms` | 写入 `2.35M/s` · 占盘 `17.12 B/s` · Cold `6,086.3 ms` | — |

## 三、`v0.6.0 → v0.7.0 → v0.8.0` 三代演进对比 {#evolution}

在相同 `ninedb-bench` 三档基准上，ZeroMetrics 从 0.6.0 经 0.7.0 到 0.8.0（`490faf7`）实现持续代际跃升：

| 规模 | 指标 | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | **ZeroMetrics 0.8.0 (`490faf7`)** | 相对 0.6.0 / 0.7.0 演进 |
| --- | --- | ---: | ---: | ---: | --- |
| `medium` | Cold Total（ms） | 1,069.9 | 335.4 | **280.6** | **3.81× vs 0.6 · -16.3% vs 0.7** |
| | Cold P99（ms） | — | 47.5 | **26.2** | **-45.0% vs 0.7** |
| | NoCache-Warm（ms） | 588.9 | 56.1 | **53.4** | **11.03× vs 0.6 · -4.8% vs 0.7** |
| | NoCache-Warm RSS（MiB） | — | 718.1 | **681.1** | **-37.0 MiB vs 0.7** |
| `highcard-500k` | Cold / NoCache-Warm（ms） | 3,553.6 / 2,862.5 | 389.3 / 149.7 | **389.3 / 149.7** | **9.13× / 19.12× vs 0.6** |
| | 静态占盘（B/样本） | 8.60 | 2.106 | **2.106** | **-75.5% vs 0.6 · -43.4% vs VM** |
| `highcard-1.14m` | Cold Total（ms） | 7,144.7 | 508.9 | **428.0** | **16.69× vs 0.6 · -15.9% vs 0.7** |
| | NoCache-Warm（ms） | 6,653.3 | 289.5 | **231.5** | **28.74× vs 0.6 · -20.0% vs 0.7** |
| | `Q86` 尾查询（ms） | — | 82.1 | **42.1** | **-48.7% vs 0.7** |
| | NoCache-Warm 峰值 RSS（MiB） | — | 1,146.2 | **1,028.8** | **-117.4 MiB vs 0.7 · -30.7% vs VM** |
| | 静态占盘（B/样本） | 10.59 | 3.901 | **3.91** | **-63.1% vs 0.6 · -40.4% vs VM** |

v0.8.0 引擎提速核心归因（详见[v0.8.0 架构演进与工程验证](./docs/vs-victoriametrics.md)）：
- **自适应 64 点字节预算 `MIN2` 页**：替代固定 16 点 `MINI` 上限，动态适应长短序列并与 v0.7.0 `MINI` 保持永久 0-ULP 双读兼容。
- **核心感知 `io_uring` 预取波次与 L0 老化压实**：消除固定并行度与高基数短生命尾查询（如 `Q86` `-48.7%`）瓶颈，同步降低 1.14M 峰值 RSS `117.4 MiB`。
- **粗分层序列聚类**：提升高基数扫描缓存局部性，零查询特化、全场景通用加速。

## 四、分查询类别与 Spotlight 剖析 {#per-category}

ZeroMetrics 在 `medium` 全部 **13/13** 类别及 `highcard-500k`、`highcard-1.14m` 全部 **17/17** 类别的冷查、无缓存热查与缓存热查汇总耗时中全部领先（下表展示完整 92 题分项基线及 v0.8.0 `Q86` 实测更新）：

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
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))`（**v0.8.0**） | **42.10 ms** | 753.37 ms | **17.89×** | — | 813.67 ms | v0.8 -48.7% |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |

::: details 展开查看三档完整分查询类别明细（v0.7.0 基线 252 题全类别领先，v0.8.0 在总耗时上进一步提速 15.9%–20.0%）

#### `highcard-1.14m`（17/17 类别领先，92 查询）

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

## 五、客观边界：VictoriaMetrics 领先项 {#vm-leads}

::: warning VictoriaMetrics v1.159.0 在 TSDB 测试中的真实领先领域
1. **`medium` 静态存储体积更小**：VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)`（VM 少 `10.2%`）。进入 50 万与 114 万高基数后，ZM 反超节省 **43.4%** 与 **40.4%**。
2. **中低基数查询峰值 RSS 更低**：
   - `medium`：无缓存热查 RSS VM `261.4` vs ZM v0.8 `681.1 MiB`；写入 RSS VM `818.3` vs ZM `911.4 MiB`。
   - `highcard-500k`：无缓存热查 RSS VM `783.3` vs ZM `989.5 MiB`（写入 RSS 则 ZM 更低：`1,159.8` vs `1,352.3 MiB`）。
   - **交叉点**：在 `highcard-1.14m` 百万序列规模，ZM v0.8 无缓存热查峰值 RSS 降至 **`1,028.8 MiB`**（比 VM `1,484.0 MiB` 低 **30.7%**），写入与冷查 RSS 亦全面低于 VM。
3. **`highcard-500k` Flush + Compact 略快**：VM `1.70 s` vs ZM `1.77 s`（`medium` 与 `1.14m` 均为 ZM 更快）。
4. **`highcard-1.14m` 冷重启 `WaitReady` P50 略快**：VM `103.8 ms` vs ZM `133.2 ms`（`medium` 与 `500k` 为 ZM 略快）。
5. **极少数单查询（Cold 5/252 题、Unc-W 12/252 题）**：多为 `0.03–0.10 ms` 极短点查及 `1.14m` `Q64`（Unc-W `0.70` vs `1.49 ms`）。
:::

## 六、Prometheus 3.17.0 Oracle 0-ULP 正确性对比 {#oracle}

`ninedb-bench` 在 `medium`（68q）与 `highcard-500k`（92q）上运行实时 **Prometheus 3.17.0** 作为黄金 Oracle 逐点比对：

| 规模（题数） | 引擎 | 逐点精确一致 | 非确定性并列 / `limit` 序 | 语义一致总计 | **实质数值 / 语义偏差** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium`（68q） | **ZeroMetrics 0.8.0** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k`（92q） | **ZeroMetrics 0.8.0** | **88 / 92** | 4（`Q86` topk 并列，`Q87–89` `limit=1000`） | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **合计（160q）** | **ZeroMetrics 0.8.0** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics 的 54 项实质偏差由 **24 项数值偏差**、**16 项时间戳网格对齐偏差**、**10 项返回点数偏差**、**3 项缺失序列**与 **1 项语义差异**组成；ZeroMetrics 保持 **0 项实质偏差**，同时在独立兼容套件通过 `2,977` 项官方语料、`660/660` 上游合规测试与 `681/681` 实时差分。

## 七、原生 Linux `io_uring` 与 Zerolang SIMD 内核 {#io-uring}

ZeroMetrics 0.8.0 与 ZeroAgent 0.8.0 在 Linux 上均默认启用纯 `libc` 原生 `io_uring`（零外部 crate 依赖，`fallbacks = 0`），冷查 `syscr` 系统调用较 VictoriaMetrics 减少 **95.6%–97.6%**，落盘文件恒定精简为 **11 文件**（vs VM `104–114` 文件）。同时 ARM64 与 x86_64 双架构均默认启用 **61 个**静态验证 [zerolang](https://github.com/vercel-labs/zerolang) 原生叶函数（共 122 个），可用 `--no-zerolang` 一键对照纯 Rust 路径。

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
- **软件版本**：ZeroMetrics `0.8.0`（`490faf7`）、ZeroAgent `0.8.0`（`a95e0e1`）、VictoriaMetrics & `vmagent-prod` `v1.159.0`、Prometheus `3.17.0`。

```bash
# 1. 在 OrbStack Linux 内构建 v0.8.0 全部组件（含 zeroagent）
make tools
make build-all

# 2. 静态检查、双架构内核、单元/属性/黄金升级测试、崩溃恢复与 Prometheus 3.17 兼容性
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat
```
