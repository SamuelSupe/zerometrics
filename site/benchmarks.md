---
description: ZeroMetrics 0.7.0 与 VictoriaMetrics v1.159.0 的全量裸机未修改 ninedb-bench 对比：三档规模、252 条查询、真实 drop_caches 冷查、原生 Linux io_uring 遥测与 Prometheus 3.17.0 Oracle 0-ULP 正确性验证。
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from './.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 完整对比报告 · 9 页矢量图表',
    title: 'ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 全量裸机 ninedb-bench 报告',
    desc: '三档规模（medium 68q / highcard-500k 92q / highcard-1.14m 92q）、252 条查询冷热对比、原生 io_uring 遥测、Prometheus 3.17.0 0-ULP 正确性核验与 v0.6.0 架构演进。',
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

# ZeroMetrics 0.7.0 vs VictoriaMetrics 性能与正确性对比

在未修改的裸机 `ninedb-bench` 全量套件（`medium` 7.86 万序列 / `highcard-500k` 54.1 万序列 / `highcard-1.14m` 113.9 万序列，共 **252 条查询**）中，**ZeroMetrics 0.7.0**（`c5ef068`）与 **VictoriaMetrics v1.159.0** 在同一台 OrbStack Linux ARM64 主机上背靠背运行，每次冷查前执行真实内核页缓存清理（`sync && echo 3 > /proc/sys/vm/drop_caches`）。

- **查询速度全面领先**：冷查总耗时快 **2.53×–13.00×**，无缓存热查快 **8.70×–16.92×**，默认缓存热查快 **8.35×–53.60×**；全部 252 条冷查询中 ZeroMetrics **245 胜 / 5 负 / 2 平**（严格比较 247 / 5）。
- **写入与高基数存储优势**：写入吞吐快 **1.84×–2.27×**（`7.46M–11.72M samples/s`）；50 万与 114 万高基数场景落盘空间比 VictoriaMetrics 减少 **43.4%** 与 **40.5%**。
- **Prometheus 3.17.0 Oracle 0-ULP 正确性**：两档 160 条查询对实时 Prometheus 3.17.0 逐点核验，ZeroMetrics 达成 **156/160 精确匹配、160/160 语义一致（0 项实质偏差）**，VictoriaMetrics 为 `101/160` 精确、`106/160` 语义一致（**54 项实质数值或对齐偏差**）。
- **客观边界同样透明**：VictoriaMetrics 在 `medium` 静态存储（`1.725` vs `1.921 B/s`）、`medium`/`500k` 查询峰值 RSS、`500k` Flush+Compact（`1.70s` vs `1.77s`）以及 `1.14m` 冷重启 P50（`103.8 ms` vs `133.2 ms`）等项目上领先；具体数据见[客观边界：VictoriaMetrics 领先项](#vm-leads)。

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

::: info 测试公平性与防作弊声明
1. **未修改基准**：完全沿用上游 `ninedb-bench` 的 `schema.go`、`generator.go`、`proto.go`、68/92 条标准查询与 Prometheus Oracle 比对逻辑，零查询特化、零硬编码快路径。
2. **同机背靠背隔离**：OrbStack Linux（`ubuntu`，`7.2.12-orbstack` aarch64，17 vCPU / 31.36 GiB RAM，原生 Linux 文件系统），每次仅运行一个被测进程，写入批次完全相同（8 并发，20k 样本/批）。
3. **真实冷启动与双热态**：每个查询类别前执行进程重启 + `sync && echo 3 > /proc/sys/vm/drop_caches`（`per_category` ColdMode）；热查询同时测量**关闭缓存**（VM `-search.disableCache` vs ZM `query_result_cache=false`）与**默认缓存**三轮中位数。
:::

## 交互式三规模核心对比 {#interactive}

切换不同基数规模，查看冷查、无缓存热查、默认缓存热查、写入吞吐、静态占盘、冷查峰值 RSS、Oracle 正确性与 `io_uring` 遥测的实测对照。

<QueryBench :embedded="true" />

## 三规模全维度总表 {#scorecard}

下表汇总三档裸机测试的全部核心指标（ZM = ZeroMetrics `0.7.0`，VM = VictoriaMetrics `v1.159.0`，Prom = Prometheus `3.17.0` Oracle 基线）。**加粗数值**表示该项在 ZM 与 VM 对照中的领先方。

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **写入壁钟 / CPU（s）** | **5.02 / 15.22** vs 9.79 / 55.87 | **6.09 / 19.73** vs 13.80 / 88.75 | **5.75 / 18.71** vs 10.59 / 70.70 |
| **Flush + Compact（s）** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **静态占盘（MiB · B/样本）** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720，**-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556，**-40.5%**) |
| **落盘文件数** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **冷重启 WaitReady P50 / Max（ms）** | **103.3 / 106.1** vs 104.6 / 109.5 | **102.8 / 109.2** vs 103.3 / 110.8 | 133.2 / 156.0 vs **103.8 / 112.8** |
| **Cold Total（ms）** | **335.4** vs 847.4（**2.53×**） | **389.3** vs 3,183.3（**8.18×**） | **508.9** vs 6,617.7（**13.00×**） |
| **Cold Geomean / P50（ms）** | **1.65 / 1.79** vs 7.03 / 6.23 | **1.16 / 1.05** vs 8.58 / 7.33 | **1.18 / 0.93** vs 8.72 / 7.12 |
| **Cold P95 / P99（ms）** | **20.6 / 47.5** vs 40.9 / 54.0 | **22.4 / 92.7** vs 222.8 / 507.1 | **46.1 / 82.1** vs 704.5 / 1,334.4 |
| **NoCache-Warm Total（ms）** | **56.1** vs 487.9（**8.70×**） | **149.7** vs 1,981.7（**13.24×**） | **289.5** vs 4,898.9（**16.92×**） |
| **NoCache-Warm P99（ms）** | **4.2** vs 36.5（**8.68×**） | **23.2** vs 282.7（**12.21×**） | **72.0** vs 835.7（**11.61×**） |
| **Cached-Warm Total（ms）** | **23.8** vs 198.9（**8.35×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **Cold 磁盘读（MiB） / `syscr`** | **305.8 / 54** vs 309.5 / 2,232 | **253.0 / 134** vs 429.5 / 3,340 | **224.3 / 131** vs 474.3 / 3,007 |
| **峰值 RSS：写入 / 冷查 / 无缓存热（MiB）** | 911.4 / 357.0 / 718.1 vs **818.3 / 160.5 / 261.4** | **1,159.8** / 722.3 / 989.5 vs 1,352.3 / **466.0 / 783.3** | **1,366.4 / 790.6 / 1,146.2** vs 1,847.3 / 1,038.7 / 1,484.0 |
| **查询胜负（Cold ±5% 容差）** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** |
| **查询胜负（NoCache-Warm ±5%）** | **66W / 2L / 0T** | **87W / 5L / 0T** | **85W / 5L / 2T** |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 项实质偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 偏差） | 未跑 Prometheus |
| **Prometheus 3.17.0 参考基线** | 写入 `2.46M/s` · 占盘 `751.9 MiB (13.41 B/s)` · Cold `3,426.8 ms` · Warm `3,309.0 ms` | 写入 `2.35M/s` · 占盘 `937.3 MiB (17.12 B/s)` · Cold `6,086.3 ms` · Warm `5,841.1 ms` | — |

::: tip 252 条查询总计胜负分布（±5% 平局带）
- **冷查（Cold）**：ZeroMetrics **245 胜 / 5 负 / 2 平**（严格比较 **247 胜 / 5 负**，胜率 **98.0%**）。
- **无缓存热查（NoCache-Warm）**：ZeroMetrics **238 胜 / 12 负 / 2 平**（严格比较 **239 胜 / 13 负**）。
- **默认缓存热查（Cached-Warm）**：ZeroMetrics **241 胜 / 10 负 / 1 平**（严格比较 **242 胜 / 10 负**）。
:::

## 分查询类别对比 {#per-category}

ZeroMetrics 在 `medium` 的全部 **13/13** 类别和 `highcard-500k`、`highcard-1.14m` 的全部 **17/17** 类别的 Cold、NoCache-Warm 与 Cached-Warm 汇总耗时中全部领先。

### `highcard-1.14m`（17/17 全类别领先，92 查询）

| 查询类别 | 题数 | ZM Cold (ms) | VM Cold (ms) | Cold 提速 | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W 提速 | ZM Cached-W (ms) | VM Cached-W (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.84 | 17.68 | **3.65×** | 0.63 | 0.87 | **1.37×** | 0.53 | 0.81 |
| `low_card_aggr` | 6 | 3.19 | 11.41 | **3.58×** | 0.57 | 2.25 | **3.95×** | 0.34 | 1.53 |
| `mid_card_rollup` | 6 | 8.10 | 42.66 | **5.27×** | 2.68 | 15.84 | **5.90×** | 1.02 | 9.27 |
| `high_card_selective` | 6 | 4.33 | 23.23 | **5.36×** | 0.62 | 1.04 | **1.68×** | 0.43 | 0.86 |
| `high_card_fanout` | 6 | 13.38 | 91.22 | **6.82×** | 6.56 | 52.93 | **8.07×** | 2.37 | 30.44 |
| `histogram_quantile` | 6 | 16.47 | 70.53 | **4.28×** | 5.81 | 34.21 | **5.89×** | 1.53 | 13.24 |
| `high_churn` | 5 | 5.34 | 41.14 | **7.70×** | 1.65 | 8.47 | **5.13×** | 0.49 | 10.67 |
| `binary_joins` | 7 | 20.27 | 98.87 | **4.88×** | 7.59 | 37.83 | **4.99×** | 2.32 | 14.34 |
| `subquery_sparse` | 5 | 6.49 | 47.45 | **7.32×** | 1.45 | 9.02 | **6.20×** | 1.04 | 5.26 |
| `metadata` | 5 | 1.77 | 6.95 | **3.93×** | 0.76 | 1.45 | **1.91×** | 0.73 | 1.65 |
| `nested_aggr` | 2 | 4.76 | 21.13 | **4.44×** | 1.43 | 7.82 | **5.46×** | 0.43 | 3.67 |
| `window_stats` | 5 | 8.66 | 27.30 | **3.15×** | 2.25 | 5.99 | **2.67×** | 0.78 | 6.24 |
| `set_transform` | 3 | 6.66 | 36.61 | **5.50×** | 1.73 | 9.47 | **5.47×** | 1.64 | 9.27 |
| `uhc_regex_neg` | 6 | 32.92 | 218.91 | **6.65×** | 4.46 | 22.91 | **5.14×** | 4.75 | 22.24 |
| `uhc_wide_aggr` | 6 | 126.61 | 1,420.80 | **11.22×** | 69.08 | 1,015.09 | **14.69×** | 20.75 | 615.65 |
| `uhc_ephemeral` | 6 | 242.39 | 4,296.30 | **17.72×** | 180.11 | 3,574.43 | **19.85×** | 25.59 | 2,730.11 |
| `uhc_metadata` | 6 | 2.78 | 145.53 | **52.43×** | 2.07 | 99.29 | **48.01×** | 1.89 | 96.38 |

### `medium`（13/13 全类别领先，68 查询）

| 查询类别 | 题数 | ZM Cold (ms) | VM Cold (ms) | Cold 提速 | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W 提速 | ZM Cached-W (ms) | VM Cached-W (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 3.96 | 16.31 | **4.12×** | 0.54 | 1.06 | **1.97×** | 0.35 | 3.17 |
| `low_card_aggr` | 6 | 6.10 | 30.15 | **4.94×** | 0.93 | 6.18 | **6.64×** | 0.29 | 5.22 |
| `mid_card_rollup` | 6 | 26.08 | 69.95 | **2.68×** | 4.45 | 39.80 | **8.95×** | 3.26 | 16.16 |
| `high_card_selective` | 6 | 10.23 | 17.29 | **1.69×** | 0.63 | 1.78 | **2.85×** | 0.36 | 2.17 |
| `high_card_fanout` | 6 | 50.20 | 177.45 | **3.53×** | 10.97 | 119.65 | **10.91×** | 3.35 | 44.30 |
| `histogram_quantile` | 6 | 62.50 | 144.43 | **2.31×** | 9.69 | 91.67 | **9.46×** | 2.42 | 26.63 |
| `high_churn` | 5 | 16.92 | 61.21 | **3.62×** | 4.53 | 39.91 | **8.80×** | 1.31 | 11.90 |
| `binary_joins` | 7 | 70.56 | 153.66 | **2.18×** | 11.33 | 97.05 | **8.56×** | 3.85 | 30.14 |
| `subquery_sparse` | 5 | 21.06 | 50.26 | **2.39×** | 2.40 | 20.44 | **8.52×** | 1.75 | 6.27 |
| `metadata` | 5 | 3.39 | 15.52 | **4.58×** | 1.67 | 6.04 | **3.62×** | 1.71 | 5.65 |
| `nested_aggr` | 2 | 17.91 | 33.74 | **1.88×** | 3.06 | 23.30 | **7.61×** | 0.84 | 9.41 |
| `window_stats` | 5 | 22.30 | 36.06 | **1.62×** | 3.19 | 19.12 | **5.99×** | 1.54 | 15.91 |
| `set_transform` | 3 | 24.19 | 41.41 | **1.71×** | 2.70 | 21.86 | **8.08×** | 2.76 | 21.97 |

::: details 展开查看 `highcard-500k` 全部 17 类别明细（17/17 领先，92 查询）

| 查询类别 | 题数 | ZM Cold (ms) | VM Cold (ms) | Cold 提速 | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W 提速 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.36 | 9.39 | **2.15×** | 0.48 | 0.88 | **1.83×** |
| `low_card_aggr` | 6 | 3.90 | 20.89 | **5.35×** | 0.69 | 3.17 | **4.58×** |
| `mid_card_rollup` | 6 | 9.93 | 48.72 | **4.91×** | 3.34 | 18.96 | **5.68×** |
| `high_card_selective` | 6 | 3.60 | 25.56 | **7.10×** | 0.62 | 1.19 | **1.93×** |
| `high_card_fanout` | 6 | 17.66 | 106.62 | **6.04×** | 7.29 | 57.50 | **7.89×** |
| `histogram_quantile` | 6 | 23.06 | 96.51 | **4.19×** | 7.81 | 39.21 | **5.02×** |
| `high_churn` | 5 | 5.78 | 45.84 | **7.93×** | 2.28 | 11.77 | **5.15×** |
| `binary_joins` | 7 | 26.07 | 119.22 | **4.57×** | 7.41 | 45.29 | **6.11×** |
| `subquery_sparse` | 5 | 7.06 | 47.49 | **6.73×** | 1.66 | 9.62 | **5.81×** |
| `metadata` | 5 | 3.19 | 17.57 | **5.51×** | 0.82 | 2.12 | **2.59×** |
| `nested_aggr` | 2 | 6.80 | 31.12 | **4.58×** | 1.67 | 9.04 | **5.40×** |
| `window_stats` | 5 | 7.55 | 34.88 | **4.62×** | 1.59 | 9.01 | **5.65×** |
| `set_transform` | 3 | 7.97 | 32.91 | **4.13×** | 1.72 | 9.93 | **5.77×** |
| `uhc_regex_neg` | 6 | 39.22 | 148.64 | **3.79×** | 3.00 | 14.49 | **4.83×** |
| `uhc_wide_aggr` | 6 | 131.80 | 983.69 | **7.46×** | 43.33 | 695.14 | **16.04×** |
| `uhc_ephemeral` | 6 | 89.36 | 1,334.59 | **14.93×** | 64.46 | 1,013.87 | **15.73×** |
| `uhc_metadata` | 6 | 1.96 | 79.62 | **40.56×** | 1.51 | 40.46 | **26.79×** |

:::

## 14 条代表性 Spotlight 查询（`highcard-1.14m`） {#spotlight}

涵盖典型范围聚合、分位数、稀疏子查询、`group_left` 关联、窗口统计、高基数正则子串、30 万 UHC 宽聚合、80 万短生命序列与高基数元数据检索。

| ID | 类别 | PromQL / API 表达式 | ZM Cold | VM Cold | Cold 比 | ZM Unc-W | VM Unc-W | Unc-W 比 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Q18` | `mid_card_rollup` | `sum by (region) (rate(http_request_errors_total[5m]))` | 0.76 ms | 3.40 ms | **4.46×** | 0.31 ms | 1.47 ms | **4.74×** |
| `Q31` | `histogram_quantile` | `histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))` | 8.94 ms | 26.05 ms | **2.91×** | 0.97 ms | 8.23 ms | **8.50×** |
| `Q32` | `histogram_quantile` | `histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{service="api-gateway"}[5m])))` | 0.67 ms | 2.34 ms | **3.52×** | 0.49 ms | 1.25 ms | **2.56×** |
| `Q47` | `subquery_sparse` | `max_over_time(sum by (service) (rate(http_requests_total[5m]))[30m:1m])` | 4.30 ms | 10.71 ms | **2.49×** | 0.56 ms | 3.67 ms | **6.55×** |
| `Q58` | `binary_joins` | `sum by (team, node) (rate(http_requests_total{status="500"}[5m]) * on(pod, service) group_left(team, node) kube_pod_info)` | 1.57 ms | 8.93 ms | **5.69×** | 1.54 ms | 3.58 ms | **2.33×** |
| `Q64` | `window_stats` | `avg by (region) (stddev_over_time(node_memory_bytes[1h]))` | 2.03 ms | 4.57 ms | **2.25×** | 1.49 ms | **0.70 ms** | 0.47× |
| `Q71` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{pod_id=~".*deadbeef.*"}[5m]))` | 1.30 ms | 32.16 ms | **24.70×** | 0.15 ms | 0.24 ms | **1.63×** |
| `Q72` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{client_id=~".*0042.*"}[5m]))` | 23.59 ms | 56.40 ms | **2.39×** | 0.67 ms | 2.86 ms | **4.28×** |
| `Q75` | `uhc_wide_aggr` | `sum by (region) (rate(edge_requests_total[5m]))` | 58.89 ms | 704.52 ms | **11.96×** | 9.03 ms | 300.47 ms | **33.27×** |
| `Q83` | `uhc_ephemeral` | `max by (namespace) (ephemeral_job_duration_seconds)` | 41.91 ms | 810.61 ms | **19.34×** | 41.97 ms | 806.65 ms | **19.22×** |
| `Q84` | `uhc_ephemeral` | `max_over_time(ephemeral_job_duration_seconds{service="api-gateway",worker_pool="pool-00"}[30m])` | 1.76 ms | 25.50 ms | **14.50×** | 1.77 ms | 13.72 ms | **7.76×** |
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))` | 82.10 ms | 753.37 ms | **9.18×** | 72.01 ms | 813.67 ms | **11.30×** |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |
| `Q92` | `uhc_metadata` | `labels(edge_requests_total)` | 0.12 ms | 1.03 ms | **8.45×** | 0.11 ms | 0.15 ms | **1.37×** |

## 客观边界：VictoriaMetrics 领先项 {#vm-leads}

为了避免片面呈现，以下完整列出本次裸机测试中 **VictoriaMetrics v1.159.0 领先 ZeroMetrics 0.7.0 的全部 8 项宏观指标与单查询明细**：

::: warning VictoriaMetrics 的真实领先领域
1. **`medium` 静态存储体积更小**：VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)`（VM 少 `10.2%`）。在 7.86 万中等基数下样本占绝对多数，VM 的块编码略更紧凑；进入 50 万与 114 万高基数后，ZM 凭借 `ZMPS0003` + `ZMSEG007` 反超节省 **43.4%** 与 **40.5%**。
2. **中低基数查询峰值 RSS 更低**：
   - `medium`：写入 RSS VM `818.3` vs ZM `911.4 MiB`；冷查 RSS VM `160.5` vs ZM `357.0 MiB`；无缓存热查 RSS VM `261.4` vs ZM `718.1 MiB`。
   - `highcard-500k`：冷查 RSS VM `466.0` vs ZM `722.3 MiB`；无缓存热查 RSS VM `783.3` vs ZM `989.5 MiB`（写入 RSS 则 ZM 更低：`1,159.8` vs `1,352.3 MiB`）。
   - **交叉点**：在 `highcard-1.14m` 百万序列规模，ZM 的写入（`1,366.4` vs `1,847.3 MiB`）、冷查（`790.6` vs `1,038.7 MiB`）与无缓存热查（`1,146.2` vs `1,484.0 MiB`）三态峰值 RSS 全面反超低于 VM。
3. **`highcard-500k` Flush + Compact 略快**：VM `1.70 s` vs ZM `1.77 s`（`medium` 与 `1.14m` 均为 ZM 更快）。
4. **`highcard-1.14m` 冷重启 `WaitReady` P50 略快**：VM `103.8 ms` vs ZM `133.2 ms`（`medium` `103.3 vs 104.6 ms` 与 `500k` `102.8 vs 103.3 ms` 均为 ZM 略快）。
:::

### 全部 252 题中 VictoriaMetrics 胜出的单查询

- **冷查（Cold，共 5 题，占 2.0%）**：
  - `medium`（3 题）：`Q23`（`high_card_selective`，`4.81` vs `6.04 ms`）、`Q59`（`nested_aggr`，`13.25` vs `16.08 ms`）、`Q31`（`histogram_quantile`，`40.65` vs `47.53 ms`）。
  - `highcard-500k`（1 题）：`Q55`（`metadata`，`0.39` vs `1.09 ms`）。
  - `highcard-1.14m`（1 题）：`Q01`（`point_lookup`，`1.61` vs `2.22 ms`）。
- **无缓存热查（NoCache-Warm，共 12 题，占 4.8%）**：
  - 其中 11 题为耗时在 `0.03–0.10 ms` 量级的极短点查/选择性查询（`medium` `Q04`/`Q65`，`500k` `Q04`/`Q19`/`Q21`/`Q65`/`Q69`，`1.14m` `Q02`/`Q04`/`Q19`/`Q21`，绝对差值 `0.01–0.05 ms`），另有 1 题为 `1.14m` `Q64`（`window_stats`，VM `0.70 ms` vs ZM `1.49 ms`）。
- **默认缓存热查（Cached-Warm，共 10 题，占 4.0%）**：
  - 含三档的即时稀疏子查询 `Q47`（VM 缓存即时子查询 `0.09–0.14 ms` vs ZM `0.54–1.15 ms`，因 ZM 结果缓存主要面向范围查询），其余 7 题均为 `0.05–0.12 ms` 极短查询。

## 冷盘 I/O、落盘布局与原生 Linux `io_uring` 遥测 {#io-uring}

ZeroMetrics 0.7.0 在 Linux 上默认启用纯 `libc` 实现的原生 `io_uring`（零新增 crate 依赖），结合双缓冲波次读流水线、`IOSQE_IO_LINK` 顺序写链与 `fadvise` 预取，大幅压低冷查询阶段的内核陷入开销与小文件碎片。

| 规模 | 引擎 | Cold 磁盘读（MiB） | Cold `syscr` 读系统调用 | 落盘文件布局 |
| --- | --- | ---: | ---: | --- |
| `medium` | **ZM 0.7.0** | **305.8** | **54**（**-97.6%**） | **11 文件**：1 `.zms` (105.7M) + 1 `postings.idx` (1.5M) + 1 `series.log` (0.5M) |
| | VM v1.159.0 | 309.5 | 2,232 | 109 文件：`data_small` (17) + `indexdb` (12) + `cache` (77) + 其他 (3) |
| `highcard-500k` | **ZM 0.7.0** | **253.0**（**-41.1%**） | **134**（**-96.0%**） | **11 文件**：1 `.zms` (71.2M) + 1 `postings.idx` (34.5M) + 1 `series.log` (9.6M) |
| | VM v1.159.0 | 429.5 | 3,340 | 114 文件：`data_small` (17) + `indexdb` (17) + `cache` (77) + 其他 (3) |
| `highcard-1.14m` | **ZM 0.7.0** | **224.3**（**-52.7%**） | **131**（**-95.6%**） | **11 文件**：1 `.zms` (66.8M) + 1 `postings.idx` (72.6M) + 1 `series.log` (20.3M) |
| | VM v1.159.0 | 474.3 | 3,007 | 104 文件：`data_small` (12) + `indexdb` (12) + `cache` (77) + 其他 (3) |

### 冷查全过程 `zerometrics_io_uring_*` 实时遥测

| 规模 | `enabled` | 总提交 SQE | 总 `enters` | 总批量比 | 仅查询批量比 | `read_ops` | `fadvise_ops` | `fallbacks` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `medium`（14 类别冷启） | `1` | 1,477 | 392 | **3.77×** | **3.87×** | 1,327 | 150 | **0** |
| `highcard-500k`（18 类别冷启） | `1` | 1,283 | 360 | **3.56×** | **4.02×** | 1,006 | 277 | **0** |
| `highcard-1.14m`（18 类别冷启） | `1` | 1,075 | 410 | **2.62×** | **3.20×** | 840 | 235 | **0** |

## Prometheus 3.17.0 Oracle 0-ULP 正确性对比 {#oracle}

`ninedb-bench` 在 `medium`（68q）与 `highcard-500k`（92q）上运行真实的 **Prometheus 3.17.0** 作为黄金 Oracle，对 ZeroMetrics 0.7.0 与 VictoriaMetrics v1.159.0 的全部查询响应逐序列、逐时间戳、逐浮点值比对。

| 规模（题数） | 引擎 | 逐点精确一致 | 非确定性并列 / `limit` 序 | 语义一致总计 | **实质数值 / 语义偏差** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium`（68q） | **ZeroMetrics 0.7.0** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k`（92q） | **ZeroMetrics 0.7.0** | **88 / 92** | 4（`Q86` topk 并列，`Q87–89` `limit=1000`） | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **合计（160q）** | **ZeroMetrics 0.7.0** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics 的 54 项实质偏差拆解为：**24 项数值偏差**（MetricsQL 的 `rate()`/`increase()` 外推与标准 PromQL 不同）、**16 项时间戳网格对齐偏差**、**10 项返回点数偏差**、**3 项缺失序列**与 **1 项语义差异**。ZeroMetrics 0.7.0 保持 **0 项实质偏差**，同时在独立兼容套件中通过 `2,977` 项官方语料、`660/660` 上游合规测试（0 跳过）与 `681/681` 实时差分（0 失败）。

## `v0.6.0 → v0.7.0` 架构演进与工程加固 {#evolution}

在相同 `ninedb-bench` 三档基准上，ZeroMetrics 0.7.0 相比 0.6.0 实现了数量级的存储与查询跃升：

| 规模 | 指标 | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | 演进幅度 |
| --- | --- | ---: | ---: | ---: |
| `medium` | Cold Total / NoCache-Warm（ms） | 1,069.9 / 588.9 | **335.4 / 56.1** | **3.19× / 10.50×** |
| | 静态存储（MiB · B/样本） | 338.6 (6.04) | **107.8 (1.92)** | **-68.2%** |
| `highcard-500k` | Cold Total / NoCache-Warm（ms） | 3,553.6 / 2,862.5 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | 静态存储（MiB · B/样本） | 470.7 (8.60) | **115.3 (2.11)** | **-75.5%** |
| | 冷查峰值 RSS（MiB） | 2,220.7 | **722.3** | **-67.5%** |
| `highcard-1.14m` | Cold Total / NoCache-Warm（ms） | 7,144.7 / 6,653.3 | **508.9 / 289.5** | **14.04× / 22.98×** |
| | 写入吞吐（M/s） | 6.26 | **7.46** | **+19.2%** |
| | 静态存储（MiB · B/样本） | 433.7 (10.59) | **159.7 (3.90)** | **-63.2%** |
| | 冷查峰值 RSS / 冷重启 P50 | 3,507.7 MiB / 466.0 ms | **790.6 MiB / 133.2 ms** | **-77.5% / 3.50×** |

核心工程变革归因（详细清单见[v0.7.0 架构演进与工程验证](./docs/vs-victoriametrics.md)）：

- **P0 统一 SoA 向量化引擎**：全面补齐 `SeriesBatch` 算子并退役旧标量路径，消除动态标量与兄弟节点导致的整树回退，同时将全仓 Rust 生产代码精简 **-30.2%**（`93,174 → 65,010` LOC）。
- **P1 持久化索引与 Trigram（`ZMPS0003`）**：持久化 Roaring 倒排与 16 分片 `MmapTrigram` + 懒加载 `CatalogSnapshot`，冷重启无需全量回放 `series.log`，高基数正则子串与 `label_values` 提速数十倍。
- **P2 紧凑列存段格式（`ZMSEG007`）**：引入 0-ULP 精确的 `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock 编码、并行 Zstd 分级压缩与单列按需解码页缓存，百万序列占盘与冷查 RSS 双双骤降。
- **原生 Linux `io_uring` 与形式化加固**：零外部依赖纯 `libc` `io_uring` 覆盖冷读流水线与同步 WAL；全仓修复 **74 个严重/高危 Bug**、形式化证明/修复 **34 项核心不变量**，Rust 单元与属性测试扩充至 **335 项**（全量变异测试 100% 击杀）。

## Zerolang SIMD 原生内核评估 {#kernels}

ZeroMetrics 0.7.0 在 Linux ARM64 与 x86_64 双架构均默认启用 **61 个**静态验证的 [zerolang](https://github.com/vercel-labs/zerolang) 原生叶函数（双架构共 122 个），覆盖批量写入收集、变长列解码、倒排集合运算、ASCII/JSON 扫描、原生直方图与 0-ULP 向量聚合。可用 `--no-zerolang` 在运行时一键对照纯 Rust 路径，或查阅[完整 8 页 Zerolang 评估 PDF 报告](#reports)。

## 在线预览完整 PDF 报告 {#preview}

<div v-for="report in reports" :key="report.url + '-preview'" style="margin-bottom: 18px;">
  <p><strong>{{ report.title }}</strong>（{{ report.tag }}） · <a :href="report.url" target="_blank" rel="noopener">新窗口打开</a> · <a :href="report.url" download>下载 PDF</a> · <a :href="report.enUrl" target="_blank" rel="noopener">English PDF</a></p>
  <details class="details custom-block" @toggle="report.open = $event.target.open">
    <summary>展开在线预览</summary>
    <iframe v-if="report.open" :title="report.title" :src="report.url" loading="lazy" style="display:block;width:100%;height:min(74vh,780px);border:0;margin-top:10px;border-radius:6px"></iframe>
  </details>
</div>

## 可复现环境与命令 {#reproduce}

- **硬件与系统**：OrbStack Linux（`ubuntu`，`7.2.12-orbstack-00394-gbecdd6130068` aarch64，17 vCPU，31.36 GiB RAM，原生 Linux 文件系统）。
- **软件版本**：ZeroMetrics `0.7.0`（`c5ef068`，`rustc 1.100.1`，`zero 0.18.2`）、VictoriaMetrics `v1.159.0`（`tags-v1.159.0-0-g23dfa56644`）、Prometheus `3.17.0`（`go1.27.4`）、Go `1.27.5`。

在本地 OrbStack Linux 环境复现完整构建、合规与压测验证：

```bash
# 1. 构建 v0.7.0 发布二进制（需在 OrbStack Linux 内执行）
make tools
make build-all

# 2. 全量静态检查、61 项双架构内核、335 项单元与属性测试、崩溃恢复与 Prometheus 3.17 兼容性
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat

# 3. 核对单机运行时 io_uring 与内核状态
curl -fsS -H @run/local/auth/101.platform.headers http://127.0.0.1:8428/metrics \
  | grep -E 'zerometrics_(io_uring|zerolang)_'
```
