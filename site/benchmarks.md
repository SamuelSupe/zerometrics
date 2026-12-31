---
description: 在同一份千万级时序数据上比较 ZeroMetrics 和 VictoriaMetrics 的查询吞吐、延迟及内存，再通过三组构建评估 Zerolang 内核的收益。
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'

const reports = ref([
  { title: 'ZeroMetrics 与 VictoriaMetrics 查询对比', pages: 3, url: withBase('/reports/zm_vs_vm_query_comparison.pdf') },
  { title: 'Zerolang SIMD 内核优化与性能评估', pages: 8, url: withBase('/reports/zerolang-optimization-report.pdf') }
])
</script>

# 性能基准与报告

在 1,005 万条时序的单机测试中，ZeroMetrics 0.6.0 的无缓存混合查询达到 **4,012.44 QPS**，P99 为 **4.63 ms**。同一负载下，VictoriaMetrics v1.159.0 为 283.44 QPS 和 62.86 ms。冷重启时，VictoriaMetrics 更早恢复查询。

[查看两份 PDF 原始报告](#reports)

## 单机查询对比 {#queries}

两个引擎在同一台 OrbStack Linux ARM64 虚拟机上依次运行。每次只启动一个被测服务，使用相同的起始时间和 **2.35 亿个样本**，全量回读核对原始数据。

- 服务端限制为 8 vCPU、16 GiB 内存，禁用交换空间。每个压测客户端单独限制为 4 vCPU、6 GiB 内存。
- 每种标准负载持续 90 秒。前三种使用 8 个并发查询，关闭两侧的结果缓存。看板使用默认结果缓存，每 10 秒同时刷新 50 个面板。
- `range` 轮询 1,200 个区间和即时查询用例。`high` 将 5 万条输入序列聚合成 4 或 10 个结果。`mixed` 在运行 `range` 的同时按每秒 100 万点写入。

### 吞吐与延迟

表中 ZM 代表 ZeroMetrics，VM 代表 VictoriaMetrics。QPS 按窗口内完成的查询计数，延迟单位为毫秒，内存为服务端匿名内存。

| 场景 | 引擎 | QPS | P50 | P95 | P99 | 内存 GiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 混合查询 | ZM | 4,012.44 | 1.77 | 3.69 | 4.63 | 1.89 |
| 混合查询 | VM | 283.44 | 26.36 | 48.94 | 62.86 | 2.03 |
| 高基数聚合 | ZM | 379.10 | 19.88 | 39.10 | 68.51 | 1.75 |
| 高基数聚合 | VM | 9.22 | 861.55 | 951.77 | 1,005.89 | 2.15 |
| 并发读写 | ZM | 3,778.84 | 1.92 | 3.86 | 4.80 | 3.47 |
| 并发读写 | VM | 271.12 | 26.88 | 53.33 | 71.62 | 4.58 |
| 看板刷新 | ZM | 5.00 | 17.67 | 84.17 | 111.92 | 1.43 |
| 看板刷新 | VM | 5.00 | 21.48 | 180.63 | 247.16 | 1.89 |

前三组的查询吞吐比（ZM ÷ VM）依次为 **14.16×、41.12×、13.94×**。看板的请求频率固定，两侧均完成每秒 5 次查询。评估看板体验时，重点看同时刷新时的尾延迟。

::: info 如何理解并发读写结果
[压测脚本](https://github.com/SamuelSupe/zerometrics/blob/main/bench/query.py) 为 ZeroMetrics 选择异步 WAL，为 VictoriaMetrics 设置 1 秒内存数据刷盘间隔。[查询窗口](https://github.com/SamuelSupe/zerometrics/blob/main/bench/query_oracle.go) 截止于并发写入开始之前，测量持续写入对历史查询的影响。新样本可见性、同步落盘能力和集群容量需要按目标副本数、[写入确认模式](./docs/cluster-design.md#持久化与可见性)和故障恢复要求单独测试。
:::

### 复杂查询与标签检索

另测 8 项 PromQL 查询和 4 项元数据请求。关闭结果缓存，每项预热两次，再分别测单客户端串行 P50 和 4 并发 QPS。下表节选了计算、返回大结果集和读取不同时间窗的场景。

| 场景 | ZM P50（ms） | VM P50（ms） | ZM QPS | VM QPS |
| --- | ---: | ---: | ---: | ---: |
| 按服务聚合 `stddev_over_time`，121 步 | 1.79 | 30.81 | 687.4 | 41.7 |
| `quantile_over_time`，即时查询 | 0.82 | 5.83 | 3,045.0 | 378.5 |
| `quantile_over_time`，121 步 | 49.52 | 105.09 | 20.8 | 9.6 |
| `service` 标签值，2 小时 | 0.09 | 0.13 | 8,182.1 | 7,622.9 |
| `service` 标签值，5 分钟 | 0.10 | 0.10 | 9,114.5 | 8,705.5 |
| `pool` 标签值，2 小时、1 万个值 | 0.66 | 8.72 | 4,102.4 | 471.3 |

12 项的 4 并发吞吐比为 1.05× 至 16.47×。同一个分位数函数从即时查询改成 121 步区间查询后，响应体达到 3.68 MB。选取压测样本时，需要同时匹配序列数、步数和返回数据量。

两侧的计数器处理规则有差异。报告第 3 页对同一条序列求 `increase(...[5m])`，得到约 300,195.30 和 300,100。迁移告警或看板时，请单独核对 `rate`、`increase` 等函数在窗口边界上的[查询语义](./promql.md)。

### 磁盘、回读与冷启动

| 指标 | ZeroMetrics | VictoriaMetrics |
| --- | ---: | ---: |
| 默认配置静态数据占盘 | 1.1 GiB | 1.3–1.4 GiB |
| 逐点回读 2.35 亿样本 | 14.96 秒 | 24.90 秒 |
| 冷重启到可查询 | 1.17–1.30 秒 | 0.27–0.53 秒 |

ZeroMetrics 默认对热数据使用 LZ4、冷数据使用 Zstd。全段切换为 Zstd 后，本次数据占用 910 MiB。冷重启时，ZeroMetrics 要校验数据页并恢复内存目录，VictoriaMetrics 按需打开索引。规划重启窗口时还应计入实际环境的流量切换和缓存预热时间。

## Zerolang 内核对照 {#kernels}

这组实验比较同一个数据库的三种构建。数据集改为 **57,200 条时序**，含规则与不规则样本、原生直方图和高基数标签。测试在 18 vCPU、31.36 GiB 内存的 ARM64 虚拟机上轮换执行，三个构建均关闭结果缓存。

| 组别 | 构建 | 比较目的 |
| --- | --- | --- |
| A | [6aa602d](https://github.com/SamuelSupe/zerometrics/commit/6aa602d)，`--no-default-features` | 保留同版 Rust 优化，禁用原生内核 |
| B | [7453c0f](https://github.com/SamuelSupe/zerometrics/commit/7453c0f)，51 个内核 | 记录优化前的端到端性能 |
| C | [6aa602d](https://github.com/SamuelSupe/zerometrics/commit/6aa602d)，61 个内核 | 评估默认构建 |

### 端到端查询

31 项主查询按几何平均汇总。C 相对 A 的 P50 加速比为 **1.214×**，4 并发吞吐比为 **1.151×**。C 相对 B 的对应结果为 **1.112×** 和 **1.109×**。下表列出部分主查询及额外 4 项列式范围查询，前三列数值均为 P50 毫秒。

| 工作负载 | A 纯 Rust | B 旧版 | C 默认 | C 组 4 并发 QPS |
| --- | ---: | ---: | ---: | ---: |
| `max_over_time`，90 分钟 | 1.16 | 0.38 | 0.34 | 6,706.4 |
| `min_over_time`，90 分钟 | 1.18 | 0.42 | 0.39 | 6,910.9 |
| 原生直方图乘 2.5，61 步 | 134.02 | 79.96 | 71.54 | 37.0 |
| 原生直方图按服务求和 | 24.46 | 32.21 | 23.11 | 145.2 |
| `predict_linear`，不规则时间列 | 10.34 | 5.46 | 5.55 | 209.2 |
| `deriv`，61 步 | 9.60 | 7.16 | 5.31 | 228.8 |
| 正则并集，16 个 pod | 0.41 | 0.60 | 0.28 | 8,718.7 |
| `stdvar_over_time` 子查询 | 34.89 | 25.86 | 24.97 | 124.9 |
| `sum_over_time` 子查询 | 32.58 | 25.08 | 23.56 | 127.2 |
| 列式求和与均值相加再除以 1,000 | 17.03 | 452.09 | 20.37 | 164.3 |
| 列式求和后执行 `clamp` | 9.35 | 128.21 | 11.52 | 272.0 |
| 列式求均值后执行 `clamp` | 8.63 | 125.80 | 12.04 | 248.6 |
| 列式求和后除以 1,000 | 9.48 | 109.22 | 11.04 | 237.8 |

**比较基线会改变结论。** 4 项列式查询中，C 相对 B 的 P50 加速比达到 9.89× 至 22.20×。A 同样包含新版列式求值逻辑，且这 4 项的延迟均低于 C。评估原生内核本身的贡献时，应比较同一提交的 A 和 C。

### 写入与检查点

以下是三轮交替测试的中位数。原生内核在不同路径上的收益有所差异。C 组的混合写入检查点耗时最短，纯 Rust 组在 OTLP 数值样本突发写入时吞吐更高。

| 工作负载与指标 | A 纯 Rust | B 旧版 | C 默认 |
| --- | ---: | ---: | ---: |
| 每秒 40 万点并发 10 个看板，写入 P99（ms） | 4.80 | 5.11 | 4.93 |
| 同一负载的检查点耗时（ms） | 151.5 | 133.6 | 133.4 |
| OTLP 数值样本突发写入（点/秒） | 725,120 | 684,836 | 702,509 |
| OTLP 指数直方图突发写入（条/秒） | 989,899 | 1,059,460 | 956,098 |
| 不规则时间列检查点耗时（ms） | 31.1 | 35.5 | 32.3 |

### 新增内核与微基准

20 项新增候选中，10 项启用，另 10 项保留 Rust 实现或改用其他算法。ARM64 和 x86_64 各有 61 个已验证的原生叶函数。下表的性能数据来自 **ARM64**，每组预热后交替测量 11 至 21 轮，取线程 CPU 时间中位数与 Rust 实现对比。x86_64 的结果覆盖静态验证和保护页测试，性能需要在目标机器上复测。

| 内核 | ARM64 输入规模 | 微基准加速比 | 记录调用次数 |
| --- | --- | ---: | ---: |
| `welford_var4` | 4 条等长序列，各至少 4 点 | 3.07–4.23× | 1,500 |
| `point24_extrema` | 至少 12 点 | 1.47–2.35× | 3,000 |
| `point24_clamp` | 至少 8 点 | 1.80–5.13× | 6,000 |
| `point24_div_scalar` | 至少 64 点 | 1.02–1.67× | 6,000 |
| `hist_scale` | 至少 64 桶 | 乘 1.21–2.03×，除 1.93× | 72,000 |
| `ts_delta_decode` | 目标列至少 32 项 | 1.02–4.00× | 5,600 |
| `sample_ts_delta` | 至少 17 个样本 | 1.25–2.81× | 50,500 |
| `postings_union` | 较短的倒排表至少 32 项 | 2.04–3.60× | 303 |
| `postings_diff` | 较短的倒排表至少 16 项 | 1.21–5.02× | 3 |
| `ascii_scan` | 至少 193 字节，长度非 64 的倍数 | 1.50–2.45× | 1,000 |

调用次数来自启用 `profile-kernels` 的单独测试，共观察到 37 个内核。加上 `--no-zerolang` 后，内核调用次数归零。报告记录的 206 次 HTTP JSON 响应比对均一致。验证方法见[构建与测试](./docs/testing.md)。

::: details 查看未启用的 10 项候选和既有内核复查结果

| 候选 | ARM64 加速比 | 采用的处理方式 |
| --- | ---: | --- |
| `hist_add_aligned` | 0.83–0.98× | 保留 LLVM 自动向量化 |
| `hist_kahan_add` | 1.04–1.08× | 在 Rust 中原地累加，省去克隆 |
| `vec_binop_f64` | 0.71–0.99× | 连续数组使用 Rust 自动向量化 |
| `vec_clamp_f64` | 3.49–10.18× | 改用直接读取原始布局的 `point24_clamp`，省去数组复制 |
| `point24_binop_aligned` | 0.65–0.96× | 按列求值，省去每步构造哈希表 |
| `point24_mul_scalar` | 0.80–0.93× | 乘法保留 Rust，除法单独加速 |
| `point24_abs` | 0.79–0.95× | 使用 Rust 列式求值 |
| `xor_delta_encode` | 0.87–1.03× | 复用输出缓冲区剩余容量 |
| `otlp_numbers` | 0.80–0.95× | 预分配批次并缓存空属性键 |
| `postings_contains` | 0.70–0.95× | 保留二分查找 |
| `key_equal`（既有） | 1.25–1.37× | 继续对 64 至 4,096 字节的键调用 `keydiff` |

:::

## 原始报告 {#reports}

<div v-for="report in reports" :key="report.url">
  <p><strong>{{ report.title }}</strong> · {{ report.pages }} 页</p>
  <p><a :href="report.url" target="_blank" rel="noopener">在新窗口打开</a> · <a :href="report.url" download>下载 PDF</a></p>
  <details class="details custom-block" @toggle="report.open = $event.target.open">
    <summary>在线预览</summary>
    <iframe v-if="report.open" :title="report.title" :src="report.url" loading="lazy" class="report-frame" style="display:block;width:100%;height:min(72vh,760px);border:0"></iframe>
  </details>
</div>
