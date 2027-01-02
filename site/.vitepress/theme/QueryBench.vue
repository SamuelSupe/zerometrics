<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData, withBase } from 'vitepress'

defineProps<{ embedded?: boolean }>()

const { lang } = useData()
const isEn = computed(() => lang.value.startsWith('en'))

type SuiteKey = 'tsdb' | 'zl-v082' | 'tsdb-v081' | 'agent'

type MetricDef = {
  key: 'cold' | 'nocacheWarm' | 'cachedWarm' | 'ingest' | 'storageBps' | 'warmRss'
  name: string
  unit: string
  direction: string
  lowerIsBetter: boolean
  digits: number
}

type ScaleBench = {
  id: string
  label: string
  subtitle: string
  series: string
  samples: string
  queries: number
  cold: [number, number]
  nocacheWarm: [number, number]
  cachedWarm: [number, number]
  ingest: [number, number]
  storageBps: [number, number]
  storageNote: [string, string]
  warmRss: [number, number]
  v08Delta: string
  oracleZm: string
  oracleVm: string
  oracleNote: string
  ioUring: string
  honestNote: string
}

type CompareMetricCard = {
  key: string
  name: string
  unit: string
  direction: string
  lowerIsBetter: boolean
  digits: number
  badgeText: string
  zaWins: boolean
  rows: { label: string; cls: 'za-v2' | 'za-v1' | 'vm'; value: number; note?: string }[]
}

type ScenarioBench = {
  id: string
  label: string
  subtitle: string
  workload: string
  summaryCards: { label: string; strong: string; small: string }[]
  metrics: CompareMetricCard[]
  honestNote: string
}

// Verified bare-metal numbers: ZeroMetrics 0.8.x (490faf7 baseline + v0.8.1 2263390/d698e14 hardening) vs VictoriaMetrics v1.159.0 on unmodified ninedb-bench.
const scales = computed<ScaleBench[]>(() => isEn.value
  ? [
      {
        id: 'highcard-1.14m',
        label: 'highcard-1.14m',
        subtitle: '1.14M series · 92 queries',
        series: '1,138,820 series (300k UHC + 800k ephemeral)',
        samples: '42.93M samples',
        queries: 92,
        cold: [428.0, 6617.7],
        nocacheWarm: [231.5, 4898.9],
        cachedWarm: [66.6, 3571.6],
        ingest: [7.46, 4.05],
        storageBps: [3.91, 6.556],
        storageNote: ['', '268.4 MiB'],
        warmRss: [1028.8, 1484.0],
        v08Delta: 'Cold 428.0 ms (15.46× vs VM) · Warm 231.5 ms (21.16×) · Q86 42.1 ms · v0.8.2 adds 73×2 Zerolang SIMD (MIN2 5.15× · Kahan Hist 2.71×)',
        oracleZm: '160 / 160 semantic parity (0 real diffs)',
        oracleVm: '106 / 160 semantic parity (54 real diffs)',
        oracleNote: 'Combined across medium + 500k vs live Prometheus 3.17.0; Prometheus skipped at 1.14m',
        ioUring: 'Core-aware io_uring waves + deadlock-free Blocks singleflight + MIN2 64-pt pages; fallbacks=0; cold syscr -95.6%',
        honestNote: 'At 1.14M scale ZM leads across cold/warm/cached speed, high-cardinality disk (-40.4%), and peak RSS (-30.7%); VM retains slightly faster cold-restart WaitReady P50 (103.8 ms vs 133.2 ms).',
      },
      {
        id: 'highcard-500k',
        label: 'highcard-500k',
        subtitle: '541k series · 92 queries',
        series: '540,820 series (200k UHC + 300k ephemeral)',
        samples: '57.42M samples',
        queries: 92,
        cold: [389.3, 3183.3],
        nocacheWarm: [149.7, 1981.7],
        cachedWarm: [43.0, 851.5],
        ingest: [9.43, 4.16],
        storageBps: [2.106, 3.720],
        storageNote: ['115.3 MiB', '203.7 MiB'],
        warmRss: [989.5, 783.3],
        v08Delta: 'Cold 8.18× vs VM · Warm 13.24× vs VM · Disk 2.106 B/s (-43.4% vs VM) · v0.8.2 adds 73×2 Zerolang SIMD (SCALED_DOD 1.60× · Welford 1.78×)',
        oracleZm: '88 / 92 exact · 92 / 92 semantic (0 real diffs)',
        oracleVm: '53 / 92 exact · 57 / 92 semantic (35 real diffs)',
        oracleNote: 'All 4 ZM diffs are non-deterministic topk ties or limit=1000 truncation order',
        ioUring: '1,283 SQEs / 360 enters (3.56×), fallbacks=0; cold syscr 134 vs 3,340 (-96.0%)',
        honestNote: 'VM achieves lower query peak RSS here (Uncached-Warm 783.3 vs 989.5 MiB) and slightly faster Flush+Compact (1.70s vs 1.77s); ZM uses less ingest RSS (1,159.8 vs 1,352.3 MiB).',
      },
      {
        id: 'medium',
        label: 'medium',
        subtitle: '78.6k series · 68 queries',
        series: '78,622 series',
        samples: '58.81M samples',
        queries: 68,
        cold: [280.6, 847.4],
        nocacheWarm: [53.4, 487.9],
        cachedWarm: [23.8, 198.9],
        ingest: [11.72, 6.00],
        storageBps: [1.921, 1.725],
        storageNote: ['107.8 MiB', '96.8 MiB'],
        warmRss: [681.1, 261.4],
        v08Delta: 'Cold 280.6 ms (3.02× vs VM) · Cold P99 26.2 ms (-45.0%) · Warm 53.4 ms (9.14× vs VM)',
        oracleZm: '68 / 68 exact match (0 diffs)',
        oracleVm: '48 / 68 exact · 49 / 68 semantic (19 real diffs)',
        oracleNote: 'Point-by-point verification across all 68 queries against live Prometheus 3.17.0',
        ioUring: '1,477 SQEs / 392 enters (3.77×), fallbacks=0; cold syscr 54 vs 2,232 (-97.6%)',
        honestNote: 'At medium cardinality VM leads in static disk size (1.725 vs 1.921 B/s) and query peak RSS (261.4 vs 681.1 MiB); ZM leads in all 13/13 query categories and ingest throughput (1.95×).',
      },
    ]
  : [
      {
        id: 'highcard-1.14m',
        label: 'highcard-1.14m',
        subtitle: '114 万序列 · 92 查询',
        series: '1,138,820 条序列（30 万 UHC + 80 万短生命）',
        samples: '4,293 万样本',
        queries: 92,
        cold: [428.0, 6617.7],
        nocacheWarm: [231.5, 4898.9],
        cachedWarm: [66.6, 3571.6],
        ingest: [7.46, 4.05],
        storageBps: [3.91, 6.556],
        storageNote: ['', '268.4 MiB'],
        warmRss: [1028.8, 1484.0],
        v08Delta: '冷查 428.0 ms（15.46× vs VM）· 热查 231.5 ms（21.16×）· Q86 42.1 ms · v0.8.2 新增 73×2 Zerolang SIMD（MIN2 5.15× · 直方图 2.71×）',
        oracleZm: '160 / 160 语义一致（0 实质偏差）',
        oracleVm: '106 / 160 语义一致（54 项实质偏差）',
        oracleNote: '两档（medium + 500k）对 live Prometheus 3.17.0 合计；1.14m 未跑 Prometheus',
        ioUring: '核心感知 io_uring 预取波次 + 无死锁 Blocks singleflight + MIN2 64 点页；fallbacks=0；冷读 syscr -95.6%',
        honestNote: '百万级规模下 ZM 在冷查/热查/缓存速度、高基数占盘（-40.4%）与峰值 RSS（-30.7%）全面领先；冷重启 WaitReady P50 为 VM 略快（103.8 ms vs 133.2 ms）。',
      },
      {
        id: 'highcard-500k',
        label: 'highcard-500k',
        subtitle: '54 万序列 · 92 查询',
        series: '540,820 条序列（20 万 UHC + 30 万短生命）',
        samples: '5,742 万样本',
        queries: 92,
        cold: [389.3, 3183.3],
        nocacheWarm: [149.7, 1981.7],
        cachedWarm: [43.0, 851.5],
        ingest: [9.43, 4.16],
        storageBps: [2.106, 3.720],
        storageNote: ['115.3 MiB', '203.7 MiB'],
        warmRss: [989.5, 783.3],
        v08Delta: '冷查 8.18× vs VM · 热查 13.24× vs VM · 占盘 2.106 B/s（省 43.4%）· v0.8.2 新增 73×2 Zerolang SIMD（SCALED_DOD 1.60× · Welford 1.78×）',
        oracleZm: '88 / 92 精确 · 92 / 92 语义（0 实质偏差）',
        oracleVm: '53 / 92 精确 · 57 / 92 语义（35 项实质偏差）',
        oracleNote: 'ZM 的 4 项差异均为 topk 等值并列或 limit=1000 截断序',
        ioUring: '1,283 次提交 / 360 次 enter（3.56×），fallbacks=0；冷读 syscr 134 vs 3,340（-96.0%）',
        honestNote: 'VM 在此规模的无缓存热查峰值 RSS（783.3 vs 989.5 MiB）与 Flush+Compact（1.70s vs 1.77s）更低；ZM 写入 RSS 更低（1,159.8 vs 1,352.3 MiB）。',
      },
      {
        id: 'medium',
        label: 'medium',
        subtitle: '7.86 万序列 · 68 查询',
        series: '78,622 条序列',
        samples: '5,881 万样本',
        queries: 68,
        cold: [280.6, 847.4],
        nocacheWarm: [53.4, 487.9],
        cachedWarm: [23.8, 198.9],
        ingest: [11.72, 6.00],
        storageBps: [1.921, 1.725],
        storageNote: ['107.8 MiB', '96.8 MiB'],
        warmRss: [681.1, 261.4],
        v08Delta: '冷查 280.6 ms（3.02× vs VM）· 冷查 P99 26.2 ms（-45.0%）· 热查 53.4 ms（9.14× vs VM）',
        oracleZm: '68 / 68 精确一致（0 偏差）',
        oracleVm: '48 / 68 精确 · 49 / 68 语义（19 项实质偏差）',
        oracleNote: '对 live Prometheus 3.17.0 逐点比对全部 68 条查询',
        ioUring: '1,477 次提交 / 392 次 enter（3.77×），fallbacks=0；冷读 syscr 54 vs 2,232（-97.6%）',
        honestNote: '中等基数下 VM 在静态占盘（1.725 vs 1.921 B/s）及查询峰值 RSS（261.4 vs 681.1 MiB）领先；ZM 在 13/13 全部查询类别与写入吞吐（1.95×）领先。',
      },
    ]
)

const metrics = computed<MetricDef[]>(() => isEn.value
  ? [
      { key: 'cold', name: 'Cold Query Total', unit: 'ms', direction: 'Lower is better', lowerIsBetter: true, digits: 1 },
      { key: 'nocacheWarm', name: 'Uncached Warm Total', unit: 'ms', direction: 'Lower is better', lowerIsBetter: true, digits: 1 },
      { key: 'cachedWarm', name: 'Cached Warm Total', unit: 'ms', direction: 'Lower is better', lowerIsBetter: true, digits: 1 },
      { key: 'ingest', name: 'Ingest Throughput', unit: 'M/s', direction: 'Higher is better', lowerIsBetter: false, digits: 2 },
      { key: 'storageBps', name: 'On-Disk Storage', unit: 'B/sample', direction: 'Lower is better', lowerIsBetter: true, digits: 3 },
      { key: 'warmRss', name: 'Query Peak RSS (Unc-W)', unit: 'MiB', direction: 'Lower is better', lowerIsBetter: true, digits: 1 },
    ]
  : [
      { key: 'cold', name: '冷查询总耗时', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'nocacheWarm', name: '无缓存热查询', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'cachedWarm', name: '默认缓存热查询', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'ingest', name: '写入吞吐', unit: 'M/s', direction: '越高越好', lowerIsBetter: false, digits: 2 },
      { key: 'storageBps', name: '静态落盘存储', unit: 'B/样本', direction: '越低越好', lowerIsBetter: true, digits: 3 },
      { key: 'warmRss', name: '无缓存热查峰值 RSS', unit: 'MiB', direction: '越低越好', lowerIsBetter: true, digits: 1 },
    ]
)

// Verified v0.8.1 TSDB W1–W7 adversarial workloads: v0.8.1 (2263390) vs v0.8.0 (197ae34), OrbStack Linux aarch64, --no-query-cache.
const tsdbV081Benches = computed<ScenarioBench[]>(() => isEn.value
  ? [
      {
        id: 'w1-w4',
        label: 'W1–W4 · 0 OOM & RSS',
        subtitle: '20M dense · 300k churn/regex · 10k native hist',
        workload: 'OrbStack Linux (17 vCPU aarch64, --no-query-cache) · v0.8.1 (2263390) vs v0.8.0 (197ae34) · 0 timeouts, 0 deadlocks, 0 false 422 OOMs',
        metrics: [
          {
            key: 'w3-rss',
            name: 'W3 · 300k Series QueryPeak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 -80.3% (5.1× less)',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (singleflight)', cls: 'za-v2', value: 219.03 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 1113.37 },
            ],
          },
          {
            key: 'w3-stats',
            name: 'W3 · stats=all (namespace!~...)',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 46.7× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 8.7 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 406.9 },
            ],
          },
          {
            key: 'w2-limit',
            name: 'W2 · label/pod/values?limit=100 (Warm)',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 17.0× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 0.36, note: 'cold 2.63 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 6.11, note: 'cold 7.68 ms' },
            ],
          },
          {
            key: 'w2-stats',
            name: 'W2 · stats=all Instant sum(rate)',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 21.5× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 3.7 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 79.0 },
            ],
          },
          {
            key: 'w1-rss',
            name: 'W1 · 20M-pt 33h QueryPeak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 -43.6% · 0 OOM',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (@256 MiB OK)', cls: 'za-v2', value: 393.23 },
              { label: 'ZeroMetrics 0.8.0 (422 OOM)', cls: 'vm', value: 697.34 },
            ],
          },
          {
            key: 'w4-rss',
            name: 'W4 · Classic+Native Hist Peak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 -49.7% · 0 OOM',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (all 3 OK)', cls: 'za-v2', value: 323.49 },
              { label: 'ZeroMetrics 0.8.0 (3× 422 OOM)', cls: 'vm', value: 643.43 },
            ],
          },
        ],
        summaryCards: [
          { label: '0 False 422 OOM @ Default 256 MiB', strong: 'W1 33h + W4 3× Native Hist → 200 OK', small: 'Streaming wave memory refund + Wave-1 adaptive sizing (050e27c)' },
          { label: 'Deadlock-Free Singleflight (2263390)', strong: '16× → 1× Cold Page Deduplication', small: 'Eliminates 293×17 miss storm & cross-wave AB-BA / Rayon deadlocks' },
          { label: 'stats=all Columnar Fast Path', strong: 'Up to 46.7× Faster Diagnostics', small: 'W3 neg_ns 406.9→8.7 ms · W2 79.0→3.7 ms · W4 classic 89.5→6.8 ms' },
        ],
        honestNote: 'Under lower lazy-page RSS (W1 -43.6%, W3 -80.3%), several uncached warm P50 queries trade modest CPU overhead (e.g. W1 avg_6h 2.62 → 4.67 ms, W3 multibranch 2.75 → 6.90 ms) while eliminating false OOMs and 5× RSS blowups.',
      },
      {
        id: 'w5-w7',
        label: 'W5–W7 · Late Write & Mixed',
        subtitle: '15% late writes · heavy PromQL · mixed RW+Meta',
        workload: 'W5 (6.5M heavy PromQL) · W6 (50k×150 with 15.3% late writes) · W7 (8 writers + 16 readers + 2 meta pollers)',
        metrics: [
          {
            key: 'w6-late',
            name: 'W6 · 15% Out-of-Order Late Ingest',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 26.2× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (batched probe)', cls: 'za-v2', value: 3.41, note: '2.20s wall' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 0.13, note: '58.82s wall' },
            ],
          },
          {
            key: 'w6-cpu',
            name: 'W6 · Late-Write Ingest CPU Time',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 13.2× less CPU',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 4.07 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 53.60 },
            ],
          },
          {
            key: 'w7-meta-qps',
            name: 'W7 · Mixed Load Metadata Lane QPS',
            unit: 'qps',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 3.81× QPS',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (meta_queries)', cls: 'za-v2', value: 229.52, note: 'P50 3.50 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 60.25, note: 'P50 22.24 ms' },
            ],
          },
          {
            key: 'w7-pod',
            name: 'W7 · Concurrent label/pod/values P50',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 10.5× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 3.44 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 36.15 },
            ],
          },
          {
            key: 'w7-ex',
            name: 'W7 · Concurrent query_exemplars P50',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 2.68× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1 (indexed)', cls: 'za-v2', value: 16.09 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 43.19 },
            ],
          },
          {
            key: 'w5-topk',
            name: 'W5 · topk(10) range60 stats=all',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 8.36× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 9.8, note: 'warm 10.15 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 81.5, note: 'warm 14.74 ms' },
            ],
          },
        ],
        summaryCards: [
          { label: 'W6 Late-Write Cliff Eliminated', strong: '0.13 → 3.41 M/s (+26.2×)', small: 'Pre-lock cached page probing + retired-segment cache eviction (RSS -33.6%)' },
          { label: 'W7 Metadata & Exemplar Isolation', strong: '229.52 qps · 0 Errors', small: 'Dedicated meta_queries lane stops heavy PromQL from starving Grafana UI' },
          { label: 'W5 Parallel Heavy PromQL', strong: 'topk 1.45–1.62× · join/replace 1.20×', small: 'Fused wave topk + parallel join/label_replace/JSON sort (-13.8% RSS)' },
        ],
        honestNote: 'In W7 mixed load, serving 3.81× more concurrent metadata/exemplar traffic alongside lazy-page decoding trades modest CPU headroom on background writers (445.2k vs 490.8k s/s, 0 errors).',
      },
    ]
  : [
      {
        id: 'w1-w4',
        label: 'W1–W4 · 0 OOM 与低内存',
        subtitle: '20M 稠密 · 300k 换代/正则 · 10k 原生直方图',
        workload: 'OrbStack Linux（17 vCPU aarch64，关闭查询缓存）· v0.8.1（2263390）对比 v0.8.0（197ae34）· 0 超时、0 死锁、0 误报 422 OOM',
        metrics: [
          {
            key: 'w3-rss',
            name: 'W3 · 30 万序列查询峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 降 80.3%（省 5.1×）',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（singleflight）', cls: 'za-v2', value: 219.03 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 1113.37 },
            ],
          },
          {
            key: 'w3-stats',
            name: 'W3 · stats=all（namespace!~...）',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 快 46.7×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 8.7 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 406.9 },
            ],
          },
          {
            key: 'w2-limit',
            name: 'W2 · label/pod/values?limit=100（热查）',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 快 17.0×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 0.36, note: '冷查 2.63 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 6.11, note: '冷查 7.68 ms' },
            ],
          },
          {
            key: 'w2-stats',
            name: 'W2 · stats=all 即时 sum(rate)',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 快 21.5×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 3.7 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 79.0 },
            ],
          },
          {
            key: 'w1-rss',
            name: 'W1 · 2000 万点 33h 查询峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 降 43.6% · 0 OOM',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（256 MiB 正常）', cls: 'za-v2', value: 393.23 },
              { label: 'ZeroMetrics 0.8.0（422 OOM）', cls: 'vm', value: 697.34 },
            ],
          },
          {
            key: 'w4-rss',
            name: 'W4 · 经典+原生直方图峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 降 49.7% · 0 OOM',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（3 题全通过）', cls: 'za-v2', value: 323.49 },
              { label: 'ZeroMetrics 0.8.0（3× 422 OOM）', cls: 'vm', value: 643.43 },
            ],
          },
        ],
        summaryCards: [
          { label: '默认 256 MiB 限额 0 误 OOM', strong: 'W1 33h + W4 3× 原生直方图 → 200 OK', small: '流式波次内存配额 RAII 退还 + Wave-1 自适应分波（050e27c）' },
          { label: '无死锁 Blocks Singleflight (2263390)', strong: '冷页读取 16× → 1× 精确去重', small: '根除 293×17 惊群风暴与跨波次 AB-BA / 嵌套 Rayon 死锁' },
          { label: 'stats=all 恢复列存快路径', strong: '排障查询提速最高 46.7×', small: 'W3 neg_ns 406.9→8.7 ms · W2 79.0→3.7 ms · W4 89.5→6.8 ms' },
        ],
        honestNote: '在显著压低峰值 RSS（W1 -43.6%、W3 -80.3%）的惰性解码策略下，部分无缓存热查 P50 有温和回升（如 W1 avg_6h 2.62 → 4.67 ms、W3 multibranch 2.75 → 6.90 ms），换取零误 OOM 与 5× 内存节省。',
      },
      {
        id: 'w5-w7',
        label: 'W5–W7 · 迟到写与混合负载',
        subtitle: '15% 乱序迟到 · 重型 PromQL · 混合读写+元数据',
        workload: 'W5（650 万点重型 PromQL）· W6（50k×150 含 15.3% 迟到写）· W7（8 写 + 16 读 + 2 元数据并发）',
        metrics: [
          {
            key: 'w6-late',
            name: 'W6 · 15% 乱序迟到写入吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 快 26.2×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（批量缓存探针）', cls: 'za-v2', value: 3.41, note: '耗时 2.20s' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 0.13, note: '耗时 58.82s' },
            ],
          },
          {
            key: 'w6-cpu',
            name: 'W6 · 迟到写入进程 CPU 耗时',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 CPU 低 13.2×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 4.07 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 53.60 },
            ],
          },
          {
            key: 'w7-meta-qps',
            name: 'W7 · 混合负载元数据泳道 QPS',
            unit: 'qps',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 QPS 提速 3.81×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（meta_queries）', cls: 'za-v2', value: 229.52, note: 'P50 3.50 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 60.25, note: 'P50 22.24 ms' },
            ],
          },
          {
            key: 'w7-pod',
            name: 'W7 · 高并发 label/pod/values P50',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 快 10.5×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 3.44 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 36.15 },
            ],
          },
          {
            key: 'w7-ex',
            name: 'W7 · 高并发 query_exemplars P50',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 快 2.68×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1（倒排索引）', cls: 'za-v2', value: 16.09 },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 43.19 },
            ],
          },
          {
            key: 'w5-topk',
            name: 'W5 · topk(10) range60 stats=all',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 快 8.36×',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.1', cls: 'za-v2', value: 9.8, note: '热查 10.15 ms' },
              { label: 'ZeroMetrics 0.8.0 (197ae34)', cls: 'vm', value: 81.5, note: '热查 14.74 ms' },
            ],
          },
        ],
        summaryCards: [
          { label: 'W6 乱序迟到悬崖彻底消除', strong: '0.13 → 3.41 M/s（+26.2×）', small: '写锁外批量页缓存探针 + 退役段缓存即时驱逐（RSS -33.6%）' },
          { label: 'W7 元数据与 Exemplar 独立泳道', strong: '229.52 qps · 0 错误', small: '独立 meta_queries 信号量避免重型 PromQL 饿死 Grafana 下拉框' },
          { label: 'W5 重型 PromQL 多核并行化', strong: 'topk 1.45–1.62× · join/replace 1.20×', small: '流式融合堆 topk + 并行 join / label_replace / JSON 排序（RSS -13.8%）' },
        ],
        honestNote: 'W7 混合负载下，元数据泳道释放了 3.81× 并发吞吐，与惰性页解码共同分摊 CPU，使后台写入略微回落（445.2k vs 490.8k s/s，全程 0 错误）。',
      },
    ]
)

// Verified ZeroAgent 0.8.1 (2263390 / d698e14, 4 threads) vs vmagent-prod v1.159.0 benchmarks.
const agentBenches = computed<ScenarioBench[]>(() => isEn.value
  ? [
      {
        id: 'pull-a1',
        label: 'A1 · Pull 50k–400k',
        subtitle: 'Pull CPU 2.5×–3.4× lower than vmagent',
        workload: '4 threads (TOKIO_WORKER_THREADS=4 / GOMAXPROCS=4) · A1a 100×500 (50k@1s) & A1b 200×2k (400k@2s) · ZeroAgent 0.8.1 (2263390) vs vmagent v1.159.0',
        metrics: [
          {
            key: 'a1b-cpu',
            name: 'A1b · 400k@2s Pull Process CPU',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 3.25×–3.37× lower CPU',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2 Zstd)', cls: 'za-v2', value: 0.78 },
              { label: 'ZeroAgent 0.8.1 (RW v1 Snappy)', cls: 'za-v1', value: 0.81 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 2.63 },
            ],
          },
          {
            key: 'a1a-cpu',
            name: 'A1a · 50k@1s Raw Pull CPU',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 2.53× lower CPU',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v1 Snappy)', cls: 'za-v2', value: 0.32 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 0.81 },
            ],
          },
          {
            key: 'a1b-wire',
            name: 'A1b · 400k@2s Outbound Wire',
            unit: 'B/sample',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 11.2× less',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2 Zstd)', cls: 'za-v2', value: 1.85 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.74 },
            ],
          },
          {
            key: 'a1a-gzip-rss',
            name: 'A1a · 50k@1s Gzip Peak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA 1.88× lower RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (Gzip v1)', cls: 'za-v2', value: 39.6, note: 'CPU 0.53s vs 0.80s' },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 74.5 },
            ],
          },
          {
            key: 'a1a-raw-rss',
            name: 'A1a · 50k@1s Raw Peak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA -24% RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (Raw v1)', cls: 'za-v1', value: 52.8 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 69.7 },
            ],
          },
          {
            key: 'binary',
            name: 'Standalone Binary Size',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA -45% smaller',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (pure zm-core)', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
        ],
        summaryCards: [
          { label: 'Pull CPU Lead Over vmagent', strong: '2.53×–3.37× Lower CPU', small: 'FlatBatch byte arena + mimalloc cuts A1b CPU from 2.04–2.19s to 0.78–0.81s' },
          { label: 'WAN Wire Bandwidth Savings', strong: '11.2×–19.7× Less Egress', small: 'RW v2 Zstd: 1.85 B/s @ 400k (vs 20.74) · 0.87 B/s @ 50k (vs 17.27)' },
          { label: 'OpenMetrics + Exemplars Fast Path', strong: 'A1c RW v2 CPU 2.76× Lower', small: 'Native inline exemplar encoding drops A1c v2 CPU from 1.05s to 0.38s' },
        ],
        honestNote: 'On A1b 400k@2s Pull, vmagent holds slightly lower peak RSS (99.0 vs ZeroAgent 110.8 MiB), while ZeroAgent 0.8.1 uses 3.25×–3.37× less CPU and up to 11.2× less wire traffic.',
      },
      {
        id: 'push-a2',
        label: 'A2 · Multi-Protocol Push',
        subtitle: '34.6M–37.9M RW · OTLP/Influx/TSDB lead',
        workload: '4 threads · ZeroAgent 0.8.1 (2263390) vs vmagent-prod v1.159.0 across RW v1/v2, OTLP/HTTP, InfluxDB, OpenTSDB & Graphite',
        metrics: [
          {
            key: 'rw-tput',
            name: 'Remote Write Push Throughput',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA v2 37.90M (5.01× vs 0.8.0)',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2→v2 Zstd)', cls: 'za-v2', value: 37.90, note: '19.7 MiB RSS' },
              { label: 'ZeroAgent 0.8.1 (RW v1→v1)', cls: 'za-v1', value: 34.58, note: '12.9s CPU' },
              { label: 'vmagent-prod v1.159.0 (RW v1)', cls: 'vm', value: 39.74, note: '21.2s CPU' },
            ],
          },
          {
            key: 'rw-cpu',
            name: 'RW v1→v1 Process CPU Time',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA 1.64× lower CPU',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v1→v1)', cls: 'za-v2', value: 12.9 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 21.2 },
            ],
          },
          {
            key: 'otlp',
            name: 'OTLP/HTTP Push Throughput',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA +28% · 2.75× less RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (38.5 MiB RSS)', cls: 'za-v2', value: 11.72, note: 'P99 2.9 ms' },
              { label: 'vmagent-prod v1.159.0 (105.8 MiB)', cls: 'vm', value: 9.15, note: 'P99 5.5 ms' },
            ],
          },
          {
            key: 'influx',
            name: 'InfluxDB Line Protocol Push',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA +3% · 2.25× less RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (38.3 MiB RSS)', cls: 'za-v2', value: 11.80, note: 'P99 2.9 ms' },
              { label: 'vmagent-prod v1.159.0 (86.3 MiB)', cls: 'vm', value: 11.46, note: 'P99 5.3 ms' },
            ],
          },
          {
            key: 'opentsdb',
            name: 'OpenTSDB HTTP Push',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA +53% · 2.58× less RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (32.6 MiB RSS)', cls: 'za-v2', value: 10.94, note: 'P99 1.7 ms' },
              { label: 'vmagent-prod v1.159.0 (84.2 MiB)', cls: 'vm', value: 7.14, note: 'P99 4.6 ms' },
            ],
          },
          {
            key: 'graphite',
            name: 'Graphite TCP Push',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'vmagent 2.2× (ZA 3.6× RSS)',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8.1 (18.5 MiB RSS)', cls: 'za-v1', value: 5.01 },
              { label: 'vmagent-prod v1.159.0 (65.9 MiB)', cls: 'vm', value: 11.24 },
            ],
          },
        ],
        summaryCards: [
          { label: 'RW Pass-Through & Zero-prost', strong: '34.58M RW v1 · 37.90M RW v2 Zstd', small: '3.80×–5.01× vs v0.8.0 with strict parity & coalescing guard (d698e14)' },
          { label: 'Multi-Protocol Victory vs vmagent', strong: 'OTLP +28% · Influx +3% · TSDB +53%', small: 'Simultaneously 2.25×–2.75× lower RSS and ~2× lower P99 latency' },
          { label: 'Zero Heap Allocation Decode', strong: '13.25 → 0.00 Allocs / Sample', small: 'RW v1 decode 128.5 → 18.9 ns (6.80×); OTLP/gRPC 4.56M s/s (1.93×)' },
        ],
        honestNote: 'vmagent retains a higher synthetic ceiling on raw RW v1→v1 push (39.74M vs ZeroAgent 34.58M s/s, though ZeroAgent uses 1.64× less CPU) and Graphite TCP (11.24M vs 5.01M s/s, where ZeroAgent uses 3.56× less RSS).',
      },
      {
        id: 'scale-a3a6',
        label: 'A3–A6 · 100-Tenant & 20k SD',
        subtitle: '-24.3× RSS · 0 STALE_NAN reload',
        workload: 'ZeroAgent 0.8.1 (2263390) vs ZeroAgent 0.8.0 (197ae34) across A3 Relabel/100-Tenant, A4 StreamAggr, A5 1→4 Fanout & A6 20k SD Reload',
        metrics: [
          {
            key: 'a3-rss',
            name: 'A3 · 100-Tenant Split Peak RSS',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 24.3× less RSS',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (bounded buffer)', cls: 'za-v2', value: 61.8 },
              { label: 'ZeroAgent 0.8.0 (197ae34)', cls: 'vm', value: 1500.0 },
            ],
          },
          {
            key: 'a3-tput',
            name: 'A3 · 100-Tenant Split Throughput',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 3.40× · 19.0× P99',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (P99 16.8 ms)', cls: 'za-v2', value: 6.61 },
              { label: 'ZeroAgent 0.8.0 (P99 319 ms)', cls: 'vm', value: 1.95 },
            ],
          },
          {
            key: 'a6-targets',
            name: 'A6 · 20k file_sd /api/v1/targets',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 5.14× · 0 STALE_NAN',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (active=2,523)', cls: 'za-v2', value: 14.8 },
              { label: 'ZeroAgent 0.8.0 (active=0 storm)', cls: 'vm', value: 76.3 },
            ],
          },
          {
            key: 'a5-hol',
            name: 'A5 · 1→4 Paced 500k HOL P50',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 7.88× · 5.72× CPU',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (CPU 1.43s)', cls: 'za-v2', value: 0.94 },
              { label: 'ZeroAgent 0.8.0 (CPU 8.18s)', cls: 'vm', value: 7.41 },
            ],
          },
        ],
        summaryCards: [
          { label: 'A3 Relabel & Multi-Tenant', strong: '20-Rule 2.88× · 100-Tenant -24.3× RSS', small: '1,500 → 61.8 MiB RSS · 20-rule + 100-tenant 3.94× sps / 8.6× less RSS' },
          { label: 'A4 StreamAggr + SplitMix64', strong: '100k CPU 1.98× · Max 4.1× Lower', small: 'Sharded lock-free group hashing (0 allocs/s) + SplitMix64 quantile RNG' },
          { label: 'A6 20k SD Hot Reload Safety', strong: '0 STALE_NAN Storm · -33%–39% RSS', small: 'Retains active targets across reload (0→2,523 active); 5.1× faster /targets' },
        ],
        honestNote: 'In A5 1→4 fan-out with 1 downed target (503), ZeroAgent 0.8.1 sustains 8.52M s/s (99.1% of 4-healthy speed, 0 HOL loss) while spooling 452 MiB asynchronously.',
      },
      {
        id: 'outage-4s',
        label: 'Outage · 4s Spool',
        subtitle: '200k/s push with 4s backend outage',
        workload: '200k samples/s sustained push · 4-second full downstream outage · 1.398M total samples · 0 lost (ZeroAgent vs vmagent v1.159.0)',
        metrics: [
          {
            key: 'drain',
            name: 'Total Recovery Drain Time',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 3,
            badgeText: 'ZA 3.1× faster (<1ms net)',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 1.000, note: '<1ms net' },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 1.000, note: '<1ms net' },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 3.130, note: '2.13s net' },
            ],
          },
          {
            key: 'rss',
            name: 'Peak RSS During Outage',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 4.1×–4.5× lower',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 19.77 },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 21.61 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 89.53 },
            ],
          },
          {
            key: 'spool',
            name: 'Persistent Disk Spool Size',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 3.0× smaller',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 5.85 },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 16.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.30 },
            ],
          },
          {
            key: 'cpu',
            name: 'Outage Process CPU (v0.8.0 baseline)',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 1.5× lower',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 1.53 },
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 1.59 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.05 },
            ],
          },
        ],
        summaryCards: [
          { label: 'Durability & Completeness', strong: '1.398M delivered · 0 lost', small: 'ZMSPOOL1 CRC32 frames + explicit ack/nack semantics' },
          { label: 'Outage Recovery Speed', strong: '1.000s total (<1ms net)', small: '3.1× faster total recovery vs vmagent 3.13s (2.13s net)' },
          { label: 'Memory & Disk Spool', strong: '19.77 MiB RSS · 5.85 MiB spool', small: '4.5× lower RSS and 3.0× smaller disk buffer vs vmagent' },
        ],
        honestNote: 'In the 4s outage baseline (a95e0e1), ZeroAgent drains 3.1× faster (1.000s total / <1ms net vs 3.13s / 2.13s net) with 0 lost samples, 4.1×–4.5× lower RSS, and 3.0× smaller disk spool; v0.8.1 further improves 1→4 fan-out HOL resilience (see A3–A6 tab).',
      },
    ]
  : [
      {
        id: 'pull-a1',
        label: 'A1 · Pull 50k–400k',
        subtitle: 'Pull CPU 比 vmagent 低 2.5×–3.4×',
        workload: '4 线程（TOKIO_WORKER_THREADS=4 / GOMAXPROCS=4）· A1a 100×500 (50k@1s) 与 A1b 200×2k (400k@2s) · ZeroAgent 0.8.1 (2263390) 对比 vmagent v1.159.0',
        metrics: [
          {
            key: 'a1b-cpu',
            name: 'A1b · 400k@2s 拉取进程 CPU',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA CPU 低 3.25×–3.37×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2 Zstd)', cls: 'za-v2', value: 0.78 },
              { label: 'ZeroAgent 0.8.1 (RW v1 Snappy)', cls: 'za-v1', value: 0.81 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 2.63 },
            ],
          },
          {
            key: 'a1a-cpu',
            name: 'A1a · 50k@1s 原始拉取 CPU',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA CPU 低 2.53×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v1 Snappy)', cls: 'za-v2', value: 0.32 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 0.81 },
            ],
          },
          {
            key: 'a1b-wire',
            name: 'A1b · 400k@2s 出口线缆带宽',
            unit: 'B/样本',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 省 11.2×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2 Zstd)', cls: 'za-v2', value: 1.85 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.74 },
            ],
          },
          {
            key: 'a1a-gzip-rss',
            name: 'A1a · 50k@1s Gzip 峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA RSS 低 1.88×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (Gzip v1)', cls: 'za-v2', value: 39.6, note: 'CPU 0.53s vs 0.80s' },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 74.5 },
            ],
          },
          {
            key: 'a1a-raw-rss',
            name: 'A1a · 50k@1s Raw 峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA RSS 降 24%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (Raw v1)', cls: 'za-v1', value: 52.8 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 69.7 },
            ],
          },
          {
            key: 'binary',
            name: '独立二进制体积',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 减小 45%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1（纯 zm-core）', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
        ],
        summaryCards: [
          { label: 'Pull CPU 全面反超 vmagent', strong: 'CPU 降低 2.53×–3.37×', small: 'FlatBatch 内存池 + mimalloc 将 A1b CPU 从 2.04–2.19s 压至 0.78–0.81s' },
          { label: '跨机房线缆带宽锐减', strong: '出口流量节省 11.2×–19.7×', small: 'RW v2 Zstd：400k 仅 1.85 B/s（vs 20.74）· 50k 仅 0.87 B/s（vs 17.27）' },
          { label: 'OpenMetrics + Exemplars 快路径', strong: 'A1c RW v2 CPU 降 2.76×', small: '快路径原生内联编码 Exemplars，A1c v2 CPU 从 1.05s 降至 0.38s' },
        ],
        honestNote: '在 A1b 400k@2s Pull 场景中，vmagent 的峰值 RSS 略低（99.0 vs ZeroAgent 110.8 MiB），而 ZeroAgent 0.8.1 的 CPU 耗时低 3.25×–3.37× 且出口线缆流量低 11.2×。',
      },
      {
        id: 'push-a2',
        label: 'A2 · 多协议推送',
        subtitle: 'RW 34.6M–37.9M · OTLP/Influx/TSDB 反超',
        workload: '4 线程 · ZeroAgent 0.8.1 (2263390) 对比 vmagent-prod v1.159.0（RW v1/v2、OTLP/HTTP、InfluxDB、OpenTSDB、Graphite）',
        metrics: [
          {
            key: 'rw-tput',
            name: 'Remote Write 推送吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA v2 37.90M（5.01× vs 0.8.0）',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v2→v2 Zstd)', cls: 'za-v2', value: 37.90, note: '19.7 MiB RSS' },
              { label: 'ZeroAgent 0.8.1 (RW v1→v1)', cls: 'za-v1', value: 34.58, note: 'CPU 12.9s' },
              { label: 'vmagent-prod v1.159.0 (RW v1)', cls: 'vm', value: 39.74, note: 'CPU 21.2s' },
            ],
          },
          {
            key: 'rw-cpu',
            name: 'RW v1→v1 进程 CPU 耗时',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA CPU 低 1.64×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (RW v1→v1)', cls: 'za-v2', value: 12.9 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 21.2 },
            ],
          },
          {
            key: 'otlp',
            name: 'OTLP/HTTP 推送吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA 快 28% · RSS 低 2.75×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (38.5 MiB RSS)', cls: 'za-v2', value: 11.72, note: 'P99 2.9 ms' },
              { label: 'vmagent-prod v1.159.0 (105.8 MiB)', cls: 'vm', value: 9.15, note: 'P99 5.5 ms' },
            ],
          },
          {
            key: 'influx',
            name: 'InfluxDB 行协议推送吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA 快 3% · RSS 低 2.25×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (38.3 MiB RSS)', cls: 'za-v2', value: 11.80, note: 'P99 2.9 ms' },
              { label: 'vmagent-prod v1.159.0 (86.3 MiB)', cls: 'vm', value: 11.46, note: 'P99 5.3 ms' },
            ],
          },
          {
            key: 'opentsdb',
            name: 'OpenTSDB HTTP 推送吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'ZA 快 53% · RSS 低 2.58×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (32.6 MiB RSS)', cls: 'za-v2', value: 10.94, note: 'P99 1.7 ms' },
              { label: 'vmagent-prod v1.159.0 (84.2 MiB)', cls: 'vm', value: 7.14, note: 'P99 4.6 ms' },
            ],
          },
          {
            key: 'graphite',
            name: 'Graphite TCP 推送吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'vmagent 快 2.2×（ZA RSS 低 3.6×）',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8.1 (18.5 MiB RSS)', cls: 'za-v1', value: 5.01 },
              { label: 'vmagent-prod v1.159.0 (65.9 MiB)', cls: 'vm', value: 11.24 },
            ],
          },
        ],
        summaryCards: [
          { label: '校验透传 + 零 prost 解码', strong: 'RW v1 34.58M · RW v2 Zstd 37.90M', small: '较 v0.8.0 提速 3.80×–5.01×，含微批合并与严格语义对齐（d698e14）' },
          { label: '多协议全面领先 vmagent', strong: 'OTLP +28% · Influx +3% · TSDB +53%', small: '同时内存低 2.25×–2.75×、P99 延迟低约 2×' },
          { label: '零堆分配解码热路径', strong: '每样本分配 13.25 → 0.00 次', small: 'RW v1 解码 128.5→18.9 ns（6.80×）；OTLP/gRPC 4.56M s/s（1.93×）' },
        ],
        honestNote: 'vmagent 在合成极限 RW v1→v1 推送峰值（39.74M vs ZeroAgent 34.58M s/s，但 ZeroAgent CPU 低 1.64×）与 Graphite TCP 吞吐（11.24M vs 5.01M s/s，ZeroAgent RSS 低 3.56×）上保持上限领先。',
      },
      {
        id: 'scale-a3a6',
        label: 'A3–A6 · 100 租户与 20k SD',
        subtitle: '内存降 24.3× · 热重载 0 STALE_NAN',
        workload: 'ZeroAgent 0.8.1 (2263390) 对比 v0.8.0 (197ae34)：A3 20 规则/100 租户、A4 流式聚合、A5 1→4 扇出与 A6 20k SD 热重载',
        metrics: [
          {
            key: 'a3-rss',
            name: 'A3 · 100 租户分流峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 内存低 24.3×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1（全局缓冲上限）', cls: 'za-v2', value: 61.8 },
              { label: 'ZeroAgent 0.8.0 (197ae34)', cls: 'vm', value: 1500.0 },
            ],
          },
          {
            key: 'a3-tput',
            name: 'A3 · 100 租户分流吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'v0.8.1 快 3.40× · P99 快 19.0×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (P99 16.8 ms)', cls: 'za-v2', value: 6.61 },
              { label: 'ZeroAgent 0.8.0 (P99 319 ms)', cls: 'vm', value: 1.95 },
            ],
          },
          {
            key: 'a6-targets',
            name: 'A6 · 20k file_sd /api/v1/targets',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'v0.8.1 快 5.14× · 0 STALE_NAN',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (active=2,523)', cls: 'za-v2', value: 14.8 },
              { label: 'ZeroAgent 0.8.0 (active=0 风暴)', cls: 'vm', value: 76.3 },
            ],
          },
          {
            key: 'a5-hol',
            name: 'A5 · 1→4 500k 队头隔离 P50',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.1 快 7.88× · CPU 低 5.72×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8.1 (CPU 1.43s)', cls: 'za-v2', value: 0.94 },
              { label: 'ZeroAgent 0.8.0 (CPU 8.18s)', cls: 'vm', value: 7.41 },
            ],
          },
        ],
        summaryCards: [
          { label: 'A3 重型 Relabel 与百租户分流', strong: '20 规则快 2.88× · 百租户 RSS 降 24.3×', small: '1,500 → 61.8 MiB；20 规则+百租户吞吐 3.94× / 内存省 8.6×' },
          { label: 'A4 StreamAggr + SplitMix64', strong: '100k CPU 降 1.98× · Max 降 4.1×', small: '分片零分配组哈希（稳态 0 allocs/s）+ SplitMix64 分位数蓄水池采样' },
          { label: 'A6 2 万目标零风暴热重载', strong: '0 STALE_NAN 风暴 · RSS 降 33%–39%', small: '重载期间平滑保留旧目标（active 0→2,523），/targets 快 5.1×' },
        ],
        honestNote: '在 A5 1→4 扇出（3 路正常 + 1 路 503 宕机）中，ZeroAgent 0.8.1 保持 8.52M s/s（达到 4 路全健康速率的 99.1%，零队头阻塞），同时异步落盘 452 MiB 缓冲。',
      },
      {
        id: 'outage-4s',
        label: '断网 · 4s 磁盘缓冲',
        subtitle: '200k/s 推送期间后端断网 4 秒',
        workload: '20 万样本/秒持续推送 · 后端断网 4 秒 · 合计 139.8 万样本 · 0 丢失（ZeroAgent 对比 vmagent v1.159.0）',
        metrics: [
          {
            key: 'drain',
            name: '断网恢复总排空时间',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 3,
            badgeText: 'ZA 快 3.1×（净排空 <1ms）',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 1.000, note: '净 <1ms' },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 1.000, note: '净 <1ms' },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 3.130, note: '净 2.13s' },
            ],
          },
          {
            key: 'rss',
            name: '断网期间峰值 RSS',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 低 4.1×–4.5×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 19.77 },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 21.61 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 89.53 },
            ],
          },
          {
            key: 'spool',
            name: '磁盘持久化缓冲占用',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 小 3.0×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 5.85 },
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 16.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.30 },
            ],
          },
          {
            key: 'cpu',
            name: '断网进程 CPU（v0.8.0 基线）',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 低 1.5×',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent (RW v1 Snappy)', cls: 'za-v1', value: 1.53 },
              { label: 'ZeroAgent (RW v2 Zstd)', cls: 'za-v2', value: 1.59 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.05 },
            ],
          },
        ],
        summaryCards: [
          { label: '端到端零丢失', strong: '139.8 万交付 · 0 丢失', small: 'ZMSPOOL1 逐帧 CRC32 校验 + 显式 ack/nack 确认' },
          { label: '恢复排空速度', strong: '总耗时 1.000s（净 <1ms）', small: '总恢复快 3.1×（vmagent 总 3.13s / 净 2.13s）' },
          { label: '内存与落盘缓冲', strong: '19.77 MiB RSS · 5.85 MiB 缓冲', small: 'RSS 低 4.5×，RW v2 Zstd 磁盘缓冲小 3.0×' },
        ],
        honestNote: '在 4 秒断网基线（a95e0e1）中，ZeroAgent 实现 139.8 万样本 0 丢失、恢复排空快 3.1×（总 1.000s / 净 <1ms vs 3.13s / 2.13s）、峰值 RSS 低 4.1×–4.5× 且磁盘缓冲小 3.0×；v0.8.1 进一步大幅增强了 1→4 扇出队头隔离（见 A3–A6 标签页）。',
      },
    ]
)

// Verified v0.8.2 73×2 (146) dual-arch Zerolang SIMD A/B benchmarks (OrbStack Linux aarch64, --release --locked, 41b6e3c + a1990e7, 0-ULP bit-exact).
const zlV082Benches = computed<ScenarioBench[]>(() => isEn.value
  ? [
      {
        id: 'zl-storage-agent',
        label: 'Storage & ZeroAgent',
        subtitle: 'MIN2 5.15× · SCALED_DOD 1.60× · Parsers 1.99×',
        workload: 'OrbStack Linux aarch64 (--release --locked, 0-ULP bit-exact, 73×2 = 146 leaves + 12×2 Guard-Page C suites) · Zerolang ON vs OFF',
        metrics: [
          {
            key: 'min2-finish',
            name: 'Group #1 · MIN2 Finish (1,024×64 jittered)',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 5.15× (4.31×–5.15×)',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (125.4 µs · regular 541.6 M/s)', cls: 'za-v2', value: 522.5 },
              { label: 'Zerolang OFF (645.5 µs Rust baseline)', cls: 'vm', value: 101.5 },
            ],
          },
          {
            key: 'min2-decode',
            name: 'Group #1 · MIN2 Decode (1,024×64 regular)',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 2.03× (2.15× jittered)',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (86.1 µs · jittered 646.5 M/s)', cls: 'za-v2', value: 760.9 },
              { label: 'Zerolang OFF (174.6 µs Rust baseline)', cls: 'vm', value: 375.3 },
            ],
          },
          {
            key: 'scaled-dod',
            name: 'Group #3 · SCALED_DOD Decode (k=0 ord-1)',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 1.60× dec · 1.31× enc',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (4.36 µs · enc 286.6 M/s)', cls: 'za-v2', value: 235.0 },
              { label: 'Zerolang OFF (6.97 µs Rust baseline)', cls: 'vm', value: 146.8 },
            ],
          },
          {
            key: 'za-graphite',
            name: 'Group #2 · ZeroAgent Graphite (10k lines)',
            unit: 'MiB/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 1.55×–1.99×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (1.17 ms · 1.99× interleaved)', cls: 'za-v2', value: 783.1 },
              { label: 'Zerolang OFF (1.81 ms Rust baseline)', cls: 'vm', value: 504.7 },
            ],
          },
          {
            key: 'za-influx',
            name: 'Group #2 · ZeroAgent InfluxDB (10k lines)',
            unit: 'MiB/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 1.27×–1.30×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (2.38 ms · find_delim4 + u64)', cls: 'za-v2', value: 472.3 },
              { label: 'Zerolang OFF (3.09 ms Rust baseline)', cls: 'vm', value: 364.6 },
            ],
          },
          {
            key: 'za-promtext',
            name: 'Group #2 · ZeroAgent PromText (50k lines)',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZL ON 1.20× faster',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (a1990e7 inline short-token)', cls: 'za-v2', value: 7.92 },
              { label: 'Zerolang OFF (Rust baseline)', cls: 'vm', value: 9.48 },
            ],
          },
        ],
        summaryCards: [
          { label: '73×2 = 146 Verified Leaves', strong: '+12 New Leaves · 12×2 Guard-Page Suites', small: 'Dual-arch ARM64 & x86_64; v0.8.2 accelerates both ZeroMetrics and ZeroAgent' },
          { label: 'MIN2 & SCALED_DOD Storage SIMD', strong: 'MIN2 Finish 4.31×–5.15× · Decode 1.43×–2.15×', small: 'SCALED_DOD encode 1.13×–1.31×, decode 1.10×–1.60×; 0-ULP IEEE-754 parity' },
          { label: 'ZeroAgent SIMD Parser Suite', strong: 'Graphite 1.99× · Influx 1.30× · PromText 1.20×', small: 'OpenTSDB 1.10× & RW v1 1.01× with UTF8_SIMD_MIN_BYTES=64 short-label guard' },
        ],
        honestNote: 'Commit a1990e7 eliminated short-token FFI tax (UTF8_SIMD_MIN_BYTES=64) so decode_rw_v1_proto stays at 1.01× (822 → 815 µs) with 0 regressions; --no-zerolang toggles pure-Rust 0-ULP fallback at runtime.',
      },
      {
        id: 'zl-promql-hist',
        label: 'PromQL SoA & Native Hist',
        subtitle: 'Welford 1.78× · Extrema 5.4 G/s · Kahan 2.71×',
        workload: 'PromQL SoA Dense (4,096 series × 240 steps = 983,040 pts) & Native Histogram (2,000 series × 160 buckets) · 0-ULP bit-exact',
        metrics: [
          {
            key: 'welford',
            name: 'Group #4 · Zero-Copy dense_welford_finite',
            unit: 'µs',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 0,
            badgeText: 'ZL ON 1.78× faster',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (a1990e7 zero-copy)', cls: 'za-v2', value: 925 },
              { label: 'Zerolang OFF (Rust scalar)', cls: 'vm', value: 1650 },
            ],
          },
          {
            key: 'extrema',
            name: 'Group #4 · accumulate_extrema (max, 4k×240)',
            unit: 'µs',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZL ON 1.24×–1.48× (5.4 G/s)',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (5,379 M/s · min 181.1 µs)', cls: 'za-v2', value: 182.8 },
              { label: 'Zerolang OFF (Rust scalar)', cls: 'vm', value: 270.3 },
            ],
          },
          {
            key: 'stddev-e2e',
            name: 'Group #4 · End-to-End stddev(m) (4k×240)',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.2 1.26× vs v0.8.1',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.2 (eval_http 5.41 ms)', cls: 'za-v2', value: 6.72 },
              { label: 'ZeroMetrics 0.8.1 Baseline (7a50296)', cls: 'vm', value: 8.44 },
            ],
          },
          {
            key: 'hist-sum',
            name: 'Group #5 · HistAccumulator::add (sum, Kahan)',
            unit: 'µs',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZL ON 2.08×–2.71×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (2.21 G bkt/s · 130 µs a1990e7)', cls: 'za-v2', value: 144.5 },
              { label: 'Zerolang OFF (817 M bkt/s Rust baseline)', cls: 'vm', value: 391.3 },
            ],
          },
          {
            key: 'hist-avg',
            name: 'Group #5 · HistAccumulator::add (avg, Kahan)',
            unit: 'µs',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 0,
            badgeText: 'ZL ON 1.41×–1.42×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON (a1990e7 · 378.9 µs on 41b6e3c)', cls: 'za-v2', value: 335 },
              { label: 'Zerolang OFF (Rust baseline)', cls: 'vm', value: 474 },
            ],
          },
          {
            key: 'hist-sub',
            name: 'Group #5 · Uncompensated FloatHistogram::sub',
            unit: 'µs',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: '1.00× (0 regression)',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.2 (inline · add 49.6 µs)', cls: 'za-v2', value: 48.2 },
              { label: 'Zerolang OFF (Rust baseline)', cls: 'vm', value: 48.1 },
            ],
          },
        ],
        summaryCards: [
          { label: 'PromQL SoA Dense (Group #4)', strong: 'Welford 1.78× · Extrema 1.24×–1.48×', small: 'Zero-copy dense_welford_finite (925 µs), 5.4 G/s min/max, dense_binop 1.00×–1.07×' },
          { label: 'Native Histogram Kahan (Group #5)', strong: 'sum 2.08×–2.71× · avg 1.41×–1.42×', small: 'hist_combine_kahan at 2.21 G bkt/s across 2,000 series × 160 buckets (0-ULP)' },
          { label: 'Zero-Regression FFI Guard (a1990e7)', strong: 'Binop 1.00×–1.07× · Uncomp Hist 1.00×', small: 'DENSE_BINOP_FFI_MIN=4096 & inline uncompensated add/sub remove FFI overhead' },
        ],
        honestNote: 'End-to-end 4,096×240 PromQL queries sit atop a ~4.5 ms MemDb::select floor (stddev 1.09×–1.26×, max 1.04×–1.21×); dense_binop (1.00×–1.07×) and uncompensated FloatHistogram::add/sub (1.00×) match LLVM auto-vectorization with zero regressions.',
      },
    ]
  : [
      {
        id: 'zl-storage-agent',
        label: '存储内核与 ZeroAgent',
        subtitle: 'MIN2 5.15× · SCALED_DOD 1.60× · 解析 1.99×',
        workload: 'OrbStack Linux aarch64（--release --locked，0-ULP 比特级一致，73×2 = 146 叶函数 + 12×2 护栏页测试）· Zerolang ON vs OFF',
        metrics: [
          {
            key: 'min2-finish',
            name: 'Group #1 · MIN2 编码（1,024×64 抖动）',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 5.15×（4.31×–5.15×）',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（125.4 µs · 规则 541.6 M/s）', cls: 'za-v2', value: 522.5 },
              { label: 'Zerolang OFF（645.5 µs 纯 Rust 基线）', cls: 'vm', value: 101.5 },
            ],
          },
          {
            key: 'min2-decode',
            name: 'Group #1 · MIN2 解码（1,024×64 规则）',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 2.03×（抖动 2.15×）',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（86.1 µs · 抖动 646.5 M/s）', cls: 'za-v2', value: 760.9 },
              { label: 'Zerolang OFF（174.6 µs 纯 Rust 基线）', cls: 'vm', value: 375.3 },
            ],
          },
          {
            key: 'scaled-dod',
            name: 'Group #3 · SCALED_DOD 解码（k=0 1 阶）',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 解码 1.60× · 编码 1.31×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（4.36 µs · 编码 286.6 M/s）', cls: 'za-v2', value: 235.0 },
              { label: 'Zerolang OFF（6.97 µs 纯 Rust 基线）', cls: 'vm', value: 146.8 },
            ],
          },
          {
            key: 'za-graphite',
            name: 'Group #2 · ZeroAgent Graphite（1 万行）',
            unit: 'MiB/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 1.55×–1.99×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（1.17 ms · 交错对照 1.99×）', cls: 'za-v2', value: 783.1 },
              { label: 'Zerolang OFF（1.81 ms 纯 Rust 基线）', cls: 'vm', value: 504.7 },
            ],
          },
          {
            key: 'za-influx',
            name: 'Group #2 · ZeroAgent InfluxDB（1 万行）',
            unit: 'MiB/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 1,
            badgeText: 'ZL ON 1.27×–1.30×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（2.38 ms · find_delim4 + u64）', cls: 'za-v2', value: 472.3 },
              { label: 'Zerolang OFF（3.09 ms 纯 Rust 基线）', cls: 'vm', value: 364.6 },
            ],
          },
          {
            key: 'za-promtext',
            name: 'Group #2 · ZeroAgent PromText（5 万行）',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZL ON 快 1.20×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（a1990e7 短词元内联扫描）', cls: 'za-v2', value: 7.92 },
              { label: 'Zerolang OFF（纯 Rust 基线）', cls: 'vm', value: 9.48 },
            ],
          },
        ],
        summaryCards: [
          { label: '73×2 = 146 静态验证叶函数', strong: '新增 12×2 叶函数 · 12×2 护栏页 C 套件', small: '覆盖 ARM64 与 x86_64，v0.8.2 首次同时加速 ZeroMetrics 与 ZeroAgent' },
          { label: 'MIN2 与 SCALED_DOD 列存加速', strong: 'MIN2 编码 4.31×–5.15× · 解码 1.43×–2.15×', small: 'SCALED_DOD 编码 1.13×–1.31×、解码 1.10×–1.60×，严格 0-ULP 一致' },
          { label: 'ZeroAgent SIMD 协议解析器', strong: 'Graphite 1.99× · Influx 1.30× · PromText 1.20×', small: 'OpenTSDB 1.10×、RW v1 1.01×，UTF8_SIMD_MIN_BYTES=64 消除短词元 FFI 开销' },
        ],
        honestNote: '提交 a1990e7 消除短词元 FFI 开销（UTF8_SIMD_MIN_BYTES=64），使 decode_rw_v1_proto 保持 1.01×（822 → 815 µs）零回退；运行时可用 --no-zerolang 切换至纯 Rust 0-ULP 回退路径。',
      },
      {
        id: 'zl-promql-hist',
        label: 'PromQL SoA 与原生直方图',
        subtitle: 'Welford 1.78× · 极值 5.4 G/s · Kahan 2.71×',
        workload: 'PromQL SoA 稠密聚合（4,096 序列 × 240 步 = 983,040 点）与原生直方图（2,000 序列 × 160 桶）· 0-ULP 比特级一致',
        metrics: [
          {
            key: 'welford',
            name: 'Group #4 · 零拷贝 dense_welford_finite',
            unit: 'µs',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 0,
            badgeText: 'ZL ON 快 1.78×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（a1990e7 零拷贝实现）', cls: 'za-v2', value: 925 },
              { label: 'Zerolang OFF（纯 Rust 标量）', cls: 'vm', value: 1650 },
            ],
          },
          {
            key: 'extrema',
            name: 'Group #4 · accumulate_extrema（max，4k×240）',
            unit: 'µs',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZL ON 1.24×–1.48×（5.4 G/s）',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（5,379 M/s · min 181.1 µs）', cls: 'za-v2', value: 182.8 },
              { label: 'Zerolang OFF（纯 Rust 标量）', cls: 'vm', value: 270.3 },
            ],
          },
          {
            key: 'stddev-e2e',
            name: 'Group #4 · 端到端 stddev(m)（4k×240）',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'v0.8.2 快 1.26× vs v0.8.1',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.2（eval_http 5.41 ms）', cls: 'za-v2', value: 6.72 },
              { label: 'ZeroMetrics 0.8.1 基线 (7a50296)', cls: 'vm', value: 8.44 },
            ],
          },
          {
            key: 'hist-sum',
            name: 'Group #5 · HistAccumulator::add（sum，Kahan）',
            unit: 'µs',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZL ON 2.08×–2.71×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（2.21 G bkt/s · 交错 130 µs）', cls: 'za-v2', value: 144.5 },
              { label: 'Zerolang OFF（817 M bkt/s 纯 Rust 基线）', cls: 'vm', value: 391.3 },
            ],
          },
          {
            key: 'hist-avg',
            name: 'Group #5 · HistAccumulator::add（avg，Kahan）',
            unit: 'µs',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 0,
            badgeText: 'ZL ON 1.41×–1.42×',
            zaWins: true,
            rows: [
              { label: 'Zerolang ON（a1990e7 · 41b6e3c 378.9 µs）', cls: 'za-v2', value: 335 },
              { label: 'Zerolang OFF（纯 Rust 基线）', cls: 'vm', value: 474 },
            ],
          },
          {
            key: 'hist-sub',
            name: 'Group #5 · 非补偿 FloatHistogram::sub',
            unit: 'µs',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: '1.00×（零回退）',
            zaWins: true,
            rows: [
              { label: 'ZeroMetrics 0.8.2（内联 · add 49.6 µs）', cls: 'za-v2', value: 48.2 },
              { label: 'Zerolang OFF（纯 Rust 基线）', cls: 'vm', value: 48.1 },
            ],
          },
        ],
        summaryCards: [
          { label: 'PromQL SoA 稠密算子（Group #4）', strong: 'Welford 1.78× · 极值 1.24×–1.48×', small: '零拷贝 dense_welford_finite（925 µs）、5.4 G/s min/max、dense_binop 1.00×–1.07×' },
          { label: '原生直方图 Kahan 归约（Group #5）', strong: 'sum 2.08×–2.71× · avg 1.41×–1.42×', small: '2,000 序列 × 160 桶 Kahan 补偿累加达 2.21 G bkt/s（严格 0-ULP）' },
          { label: '零回退 FFI 阈值治理（a1990e7）', strong: '二元运算 1.00×–1.07× · 非补偿直方图 1.00×', small: 'DENSE_BINOP_FFI_MIN=4096 与内联非补偿 add/sub 彻底消除短数组 FFI 开销' },
        ],
        honestNote: '4,096×240 端到端 PromQL 查询受约 4.5 ms 的 MemDb::select 读取底噪约束（stddev 1.09×–1.26×、max 1.04×–1.21×）；dense_binop（1.00×–1.07×）与非补偿 FloatHistogram::add/sub（1.00×）与 LLVM 自动向量化持平且零回退。',
      },
    ]
)

const ui = computed(() => isEn.value
  ? {
      heading: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 Bare-Metal Benchmarks',
      leadTsdb: 'ZeroMetrics 0.8.x vs VictoriaMetrics v1.159.0 on unmodified 3-scale ninedb-bench (real drop_caches before every cold query category).',
      leadZlV082: 'v0.8.2 expands statically verified Zerolang SIMD to 73×2 = 146 dual-arch leaves (+12 leaves, 12×2 Guard-Page suites) across both ZeroMetrics and ZeroAgent — 0-ULP bit-exact on OrbStack Linux aarch64.',
      leadTsdbV081: 'ZeroMetrics 0.8.1 (2263390) vs v0.8.0 (197ae34) across 7 adversarial TSDB workloads (W1–W7) carried into v0.8.2: 0 false OOMs, +26.2× late writes, +46.7× stats=all, -80.3% W3 RSS.',
      leadAgent: 'ZeroAgent 0.8.1/0.8.2 (4 threads) vs vmagent-prod v1.159.0 across A1–A6 & 4s outage; v0.8.2 further accelerates Graphite (1.99×), Influx (1.30×) & PromText (1.20×) via Zerolang SIMD.',
      suiteTsdb: 'TSDB · ninedb-bench vs VM',
      suiteZlV082: 'v0.8.2 · 73×2 Zerolang SIMD',
      suiteTsdbV081: 'TSDB · v0.8.1 W1–W7 Stress',
      suiteAgent: 'Collector · ZeroAgent 0.8.2 vs vmagent',
      suiteAria: 'Select benchmark suite',
      fullLinkText: 'View full benchmark',
      fullLinkUrl: '/benchmarks.html',
      pdfText: 'Download PDF Report',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      tabsAria: 'Select benchmark scenario',
      metaRuns: '8 writers · median of 3 runs',
      v08Label: 'v0.8.x Verified Gains',
      oracleLabel: 'Prometheus 3.17.0 Oracle Correctness',
      ioUringLabel: 'Native Linux io_uring & Adaptive MIN2',
      honestLabel: 'Honest Trade-Offs: ',
    }
  : {
      heading: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 裸机实测对比',
      leadTsdb: 'ZeroMetrics 0.8.x 对比 VictoriaMetrics v1.159.0：未修改三档 ninedb-bench 套件，每次冷查前真实 drop_caches。',
      leadZlV082: 'v0.8.2 将静态验证 Zerolang SIMD 扩展至 73×2 = 146 个双架构叶函数（新增 12 个、12×2 护栏页套件），同步加速 ZeroMetrics 与 ZeroAgent，OrbStack Linux aarch64 0-ULP 比特级一致。',
      leadTsdbV081: 'v0.8.2 延续的 v0.8.1（2263390）对比 v0.8.0（197ae34）7 类对抗 TSDB 负载（W1–W7）：0 误 OOM、迟到写 +26.2×、stats=all +46.7×、W3 RSS -80.3%。',
      leadAgent: 'ZeroAgent 0.8.1/0.8.2（4 线程）对比 vmagent-prod v1.159.0（A1–A6 与 4 秒断网恢复）；v0.8.2 叠加 Zerolang SIMD 进一步加速 Graphite（1.99×）、Influx（1.30×）与 PromText（1.20×）。',
      suiteTsdb: 'TSDB · ninedb-bench vs VM',
      suiteZlV082: 'v0.8.2 · 73×2 Zerolang SIMD',
      suiteTsdbV081: 'TSDB · v0.8.1 W1–W7 压测',
      suiteAgent: '采集代理 · ZeroAgent 0.8.2 vs vmagent',
      suiteAria: '选择对比测试套件',
      fullLinkText: '查看全量对比',
      fullLinkUrl: '/zh/benchmarks.html',
      pdfText: '下载 PDF 对比报告',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      tabsAria: '选择测试场景',
      metaRuns: '8 写线程 · 3 轮中位数',
      v08Label: 'v0.8.x 实测跃升',
      oracleLabel: 'Prometheus 3.17.0 Oracle 正确性',
      ioUringLabel: '原生 Linux io_uring 与自适应 MIN2',
      honestLabel: '客观边界说明：',
    }
)

const engines = ['ZeroMetrics 0.8.2', 'VictoriaMetrics v1.159.0'] as const
const activeSuite = ref<SuiteKey>('tsdb')
const selectedScaleId = ref<string>('highcard-1.14m')
const selectedZlId = ref<string>('zl-storage-agent')
const selectedV081Id = ref<string>('w1-w4')
const selectedAgentId = ref<string>('pull-a1')

const selectedScale = computed(() => scales.value.find(item => item.id === selectedScaleId.value) ?? scales.value[0])
const selectedZl = computed(() => zlV082Benches.value.find(item => item.id === selectedZlId.value) ?? zlV082Benches.value[0])
const selectedV081 = computed(() => tsdbV081Benches.value.find(item => item.id === selectedV081Id.value) ?? tsdbV081Benches.value[0])
const selectedAgent = computed(() => agentBenches.value.find(item => item.id === selectedAgentId.value) ?? agentBenches.value[0])
const activeScenario = computed(() => {
  if (activeSuite.value === 'zl-v082') return selectedZl.value
  if (activeSuite.value === 'tsdb-v081') return selectedV081.value
  return selectedAgent.value
})
const activeScenarioList = computed(() => {
  if (activeSuite.value === 'zl-v082') return zlV082Benches.value
  if (activeSuite.value === 'tsdb-v081') return tsdbV081Benches.value
  return agentBenches.value
})
const activeLead = computed(() => {
  if (activeSuite.value === 'tsdb') return ui.value.leadTsdb
  if (activeSuite.value === 'zl-v082') return ui.value.leadZlV082
  if (activeSuite.value === 'tsdb-v081') return ui.value.leadTsdbV081
  return ui.value.leadAgent
})

function selectScenario(id: string) {
  if (activeSuite.value === 'zl-v082') {
    selectedZlId.value = id
  } else if (activeSuite.value === 'tsdb-v081') {
    selectedV081Id.value = id
  } else {
    selectedAgentId.value = id
  }
}

function fmt(value: number, digits: number) {
  return new Intl.NumberFormat('en-US', {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  }).format(value)
}

function badgeFor(scale: ScaleBench, metric: MetricDef): { text: string; zmWins: boolean } {
  const [zm, vm] = scale[metric.key]
  if (metric.key === 'storageBps') {
    const deltaPct = ((zm - vm) / vm) * 100
    if (zm <= vm) {
      return {
        text: isEn.value ? `ZM -${Math.abs(deltaPct).toFixed(1)}%` : `ZM 省 ${Math.abs(deltaPct).toFixed(1)}%`,
        zmWins: true,
      }
    }
    const vmSavePct = Math.abs(((vm - zm) / zm) * 100).toFixed(1)
    return {
      text: isEn.value ? `VM -${vmSavePct}%` : `VM 少 ${vmSavePct}%`,
      zmWins: false,
    }
  }
  if (metric.key === 'warmRss') {
    if (zm <= vm) {
      const savePct = ((vm - zm) / vm) * 100
      return {
        text: isEn.value ? `ZM -${savePct.toFixed(1)}%` : `ZM 低 ${savePct.toFixed(1)}%`,
        zmWins: true,
      }
    }
    const ratio = (zm / vm).toFixed(2)
    return {
      text: isEn.value ? `VM lower (${ratio}×)` : `VM 更低（${ratio}×）`,
      zmWins: false,
    }
  }
  if (metric.lowerIsBetter) {
    if (zm <= vm) {
      const ratio = (vm / zm).toFixed(2)
      return { text: isEn.value ? `ZM ${ratio}× faster` : `ZM 快 ${ratio}×`, zmWins: true }
    }
    const ratio = (zm / vm).toFixed(2)
    return { text: isEn.value ? `VM ${ratio}× faster` : `VM 快 ${ratio}×`, zmWins: false }
  }
  if (zm >= vm) {
    const ratio = (zm / vm).toFixed(2)
    return { text: isEn.value ? `ZM ${ratio}× faster` : `ZM 快 ${ratio}×`, zmWins: true }
  }
  const ratio = (vm / zm).toFixed(2)
  return { text: isEn.value ? `VM ${ratio}× faster` : `VM 快 ${ratio}×`, zmWins: false }
}

function barWidth(values: number[], idx: number) {
  const max = Math.max(...values)
  if (max <= 0) return '0%'
  return `${Math.max(4, (values[idx] / max) * 100)}%`
}
</script>

<template>
  <section :class="embedded ? 'qb-embedded' : 'qb-section'">
    <div :class="embedded ? 'qb-inner' : 'wrap'">
      <div v-if="!embedded" class="qb-header">
        <div>
          <h2>{{ ui.heading }}</h2>
          <p class="qb-lead">{{ activeLead }}</p>
        </div>
        <div class="qb-links">
          <a class="qb-link" :href="withBase(ui.fullLinkUrl)">{{ ui.fullLinkText }} <span class="vpi-arrow-right" aria-hidden="true" /></a>
          <a class="qb-pdf" :href="withBase(ui.pdfUrl)" target="_blank" rel="noopener">{{ ui.pdfText }}</a>
        </div>
      </div>

      <div class="qb-suite-bar" role="group" :aria-label="ui.suiteAria">
        <button type="button" :aria-pressed="activeSuite === 'tsdb'" @click="activeSuite = 'tsdb'">
          {{ ui.suiteTsdb }}
        </button>
        <button type="button" :aria-pressed="activeSuite === 'zl-v082'" @click="activeSuite = 'zl-v082'">
          {{ ui.suiteZlV082 }}
        </button>
        <button type="button" :aria-pressed="activeSuite === 'tsdb-v081'" @click="activeSuite = 'tsdb-v081'">
          {{ ui.suiteTsdbV081 }}
        </button>
        <button type="button" :aria-pressed="activeSuite === 'agent'" @click="activeSuite = 'agent'">
          {{ ui.suiteAgent }}
        </button>
      </div>

      <template v-if="activeSuite === 'tsdb'">
        <div class="qb-controls">
          <div class="qb-tabs" role="group" :aria-label="ui.tabsAria">
            <button
              v-for="item in scales"
              :key="item.id"
              type="button"
              :aria-pressed="selectedScale.id === item.id"
              @click="selectedScaleId = item.id"
            >
              <strong>{{ item.label }}</strong>
              <span>{{ item.subtitle }}</span>
            </button>
          </div>
          <div class="qb-meta">
            <span>{{ selectedScale.series }}</span>
            <span>·</span>
            <span>{{ selectedScale.samples }}</span>
            <span>·</span>
            <span>{{ ui.metaRuns }}</span>
          </div>
        </div>

        <div aria-live="polite" aria-atomic="true">
          <div class="qb-grid">
            <figure v-for="metric in metrics" :key="metric.key" class="qb-card">
              <figcaption class="qb-card-head">
                <div>
                  <span class="qb-card-title">{{ metric.name }}</span>
                  <small>{{ metric.direction }}</small>
                </div>
                <span class="qb-badge" :class="badgeFor(selectedScale, metric).zmWins ? 'win' : 'vm-lead'">
                  {{ badgeFor(selectedScale, metric).text }}
                </span>
              </figcaption>
              <div v-for="(engine, i) in engines" :key="engine" class="qb-row" :class="i === 0 ? 'zm' : 'vm'">
                <div class="qb-reading">
                  <span>{{ engine }}</span>
                  <strong>
                    {{ fmt(selectedScale[metric.key][i], metric.key === 'storageBps' && selectedScale.id === 'highcard-1.14m' && i === 0 ? 2 : metric.digits) }}
                    <small>{{ metric.unit }}</small>
                    <template v-if="metric.key === 'storageBps' && selectedScale.storageNote[i]">
                      <small class="qb-sub">({{ selectedScale.storageNote[i] }})</small>
                    </template>
                  </strong>
                </div>
                <div class="qb-track">
                  <div class="qb-fill" :style="{ width: barWidth(selectedScale[metric.key], i) }" />
                </div>
              </div>
            </figure>
          </div>

          <div class="qb-summary-strip">
            <div class="qb-summary-cell">
              <span class="qb-sum-label">{{ ui.v08Label }}</span>
              <strong>{{ selectedScale.v08Delta }}</strong>
            </div>
            <div class="qb-summary-cell">
              <span class="qb-sum-label">{{ ui.oracleLabel }}</span>
              <strong>ZM {{ selectedScale.oracleZm }}</strong>
              <small>VM {{ selectedScale.oracleVm }} · {{ selectedScale.oracleNote }}</small>
            </div>
            <div class="qb-summary-cell">
              <span class="qb-sum-label">{{ ui.ioUringLabel }}</span>
              <strong>enabled = 1 · fallbacks = 0</strong>
              <small>{{ selectedScale.ioUring }}</small>
            </div>
          </div>

          <p class="qb-honest">
            <strong>{{ ui.honestLabel }}</strong>{{ selectedScale.honestNote }}
          </p>
        </div>
      </template>

      <template v-else>
        <div class="qb-controls">
          <div class="qb-tabs" role="group" :aria-label="ui.tabsAria">
            <button
              v-for="item in activeScenarioList"
              :key="item.id"
              type="button"
              :aria-pressed="activeScenario.id === item.id"
              @click="selectScenario(item.id)"
            >
              <strong>{{ item.label }}</strong>
              <span>{{ item.subtitle }}</span>
            </button>
          </div>
          <div class="qb-meta">
            <span>{{ activeScenario.workload }}</span>
          </div>
        </div>

        <div aria-live="polite" aria-atomic="true">
          <div class="qb-grid" :class="activeScenario.metrics.length === 4 ? 'qb-grid-2' : ''">
            <figure v-for="metric in activeScenario.metrics" :key="metric.key" class="qb-card">
              <figcaption class="qb-card-head">
                <div>
                  <span class="qb-card-title">{{ metric.name }}</span>
                  <small>{{ metric.direction }}</small>
                </div>
                <span class="qb-badge" :class="metric.zaWins ? 'win' : 'vm-lead'">
                  {{ metric.badgeText }}
                </span>
              </figcaption>
              <div v-for="(row, i) in metric.rows" :key="row.label" class="qb-row" :class="row.cls">
                <div class="qb-reading">
                  <span>{{ row.label }}</span>
                  <strong>
                    {{ fmt(row.value, metric.digits) }}
                    <small>{{ metric.unit }}</small>
                    <small v-if="row.note" class="qb-sub">({{ row.note }})</small>
                  </strong>
                </div>
                <div class="qb-track">
                  <div class="qb-fill" :style="{ width: barWidth(metric.rows.map(r => r.value), i) }" />
                </div>
              </div>
            </figure>
          </div>

          <div class="qb-summary-strip">
            <div v-for="card in activeScenario.summaryCards" :key="card.label" class="qb-summary-cell">
              <span class="qb-sum-label">{{ card.label }}</span>
              <strong>{{ card.strong }}</strong>
              <small>{{ card.small }}</small>
            </div>
          </div>

          <p class="qb-honest">
            <strong>{{ ui.honestLabel }}</strong>{{ activeScenario.honestNote }}
          </p>
        </div>
      </template>
    </div>
  </section>
</template>

<style scoped>
.qb-section {
  background: var(--vp-c-bg-alt);
  padding: 72px 0;
  border-bottom: 1px solid var(--vp-c-gutter);
}
.qb-embedded {
  margin: 24px 0 32px;
}
.qb-header {
  display: flex;
  align-items: flex-end;
  justify-content: space-between;
  gap: 20px;
  flex-wrap: wrap;
}
.qb-header h2 {
  font-size: 30px;
  font-weight: 660;
  letter-spacing: -.03em;
  line-height: 1.3;
  margin: 0;
}
.qb-lead {
  margin: 10px 0 0;
  color: var(--vp-c-text-2);
  font-size: 15px;
  line-height: 1.75;
}
.qb-links {
  display: flex;
  align-items: center;
  gap: 14px;
  flex-wrap: wrap;
}
.qb-link {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--vp-c-brand-1);
  font-size: 15px;
  font-weight: 580;
}
.qb-pdf {
  display: inline-flex;
  align-items: center;
  font-size: 13px;
  font-weight: 560;
  color: var(--vp-c-text-1);
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: 7px;
  padding: 6px 13px;
  transition: border-color .18s, color .18s;
}
.qb-pdf:hover {
  border-color: var(--vp-c-brand-1);
  color: var(--vp-c-brand-1);
}

.qb-suite-bar {
  display: inline-flex;
  gap: 8px;
  flex-wrap: wrap;
  margin: 24px 0 0;
  padding: 4px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
}
.qb-embedded .qb-suite-bar {
  margin-top: 0;
}
.qb-suite-bar button {
  padding: 8px 16px;
  border-radius: 7px;
  border: 0;
  background: transparent;
  color: var(--vp-c-text-2);
  font-size: 14px;
  font-weight: 600;
  cursor: pointer;
  transition: background .18s, color .18s;
}
.qb-suite-bar button:hover {
  color: var(--vp-c-text-1);
}
.qb-suite-bar button[aria-pressed="true"] {
  background: var(--vp-c-brand-3);
  color: #fff;
}

.qb-controls {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  flex-wrap: wrap;
  margin: 18px 0 18px;
}
.qb-tabs {
  display: inline-flex;
  gap: 8px;
  flex-wrap: wrap;
}
.qb-tabs button {
  display: inline-flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
  padding: 9px 15px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg);
  color: var(--vp-c-text-2);
  cursor: pointer;
  transition: border-color .18s, background .18s, color .18s;
}
.qb-tabs button strong {
  font-size: 14px;
  font-weight: 640;
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
}
.qb-tabs button span {
  font-size: 12px;
  color: var(--vp-c-text-3);
}
.qb-tabs button:hover {
  border-color: var(--vp-c-brand-1);
}
.qb-tabs button[aria-pressed="true"] {
  border-color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
}
.qb-tabs button[aria-pressed="true"] strong {
  color: var(--vp-c-brand-1);
}
.qb-meta {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  font-size: 13px;
  color: var(--vp-c-text-2);
}

.qb-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 14px;
}
.qb-grid-2,
.qb-embedded .qb-grid {
  grid-template-columns: repeat(2, minmax(0, 1fr));
}
.qb-card {
  margin: 0;
  padding: 18px 20px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
}
.qb-card-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 14px;
}
.qb-card-title {
  font-size: 15px;
  font-weight: 640;
  color: var(--vp-c-text-1);
}
.qb-card-head small {
  display: block;
  margin-top: 2px;
  font-size: 12px;
  color: var(--vp-c-text-3);
  font-weight: 450;
}
.qb-badge {
  flex-shrink: 0;
  font-size: 12px;
  font-weight: 620;
  padding: 3px 9px;
  border-radius: 999px;
  font-variant-numeric: tabular-nums;
}
.qb-badge.win {
  color: #047857;
  background: #ecfdf5;
  border: 1px solid #a7f3d0;
}
.qb-badge.vm-lead {
  color: #b45309;
  background: #fffbeb;
  border: 1px solid #fde68a;
}
:global(.dark) .qb-badge.win {
  color: #6ee7b7;
  background: #064e3b80;
  border-color: #065f46;
}
:global(.dark) .qb-badge.vm-lead {
  color: #fcd34d;
  background: #78350f66;
  border-color: #92400e;
}

.qb-row + .qb-row {
  margin-top: 12px;
}
.qb-reading {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  font-size: 13px;
  color: var(--vp-c-text-2);
}
.qb-reading strong {
  font-size: 15px;
  font-weight: 650;
  color: var(--vp-c-text-1);
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}
.qb-reading small {
  font-size: 12px;
  font-weight: 450;
  color: var(--vp-c-text-2);
  margin-left: 2px;
}
.qb-reading .qb-sub {
  color: var(--vp-c-text-3);
}
.qb-track {
  height: 9px;
  background: var(--vp-c-bg-soft);
  border-radius: 3px;
  margin-top: 6px;
  overflow: hidden;
}
.qb-fill {
  height: 100%;
  border-radius: inherit;
  transition: width .28s ease;
}
.qb-row.zm .qb-fill,
.qb-row.za-v1 .qb-fill {
  background: var(--vp-c-brand-3);
}
.qb-row.za-v2 .qb-fill {
  background: #059669;
}
.qb-row.vm .qb-fill {
  background: #ea580c;
  opacity: .78;
}

.qb-summary-strip {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
  margin-top: 14px;
}
.qb-summary-cell {
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  padding: 14px 16px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.qb-sum-label {
  font-size: 12px;
  color: var(--vp-c-text-3);
  font-weight: 560;
}
.qb-summary-cell strong {
  font-size: 14px;
  font-weight: 640;
  color: var(--vp-c-text-1);
  line-height: 1.45;
}
.qb-summary-cell small {
  font-size: 12px;
  color: var(--vp-c-text-2);
  line-height: 1.55;
}

.qb-honest {
  margin: 14px 0 0;
  padding: 12px 15px;
  border-radius: 8px;
  background: var(--vp-c-bg);
  border: 1px solid var(--vp-c-divider);
  border-left: 3px solid #d97706;
  font-size: 13px;
  line-height: 1.7;
  color: var(--vp-c-text-2);
}
.qb-honest strong {
  color: var(--vp-c-text-1);
}

@media (max-width: 1020px) {
  .qb-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .qb-summary-strip {
    grid-template-columns: 1fr;
  }
}
@media (max-width: 680px) {
  .qb-section {
    padding: 48px 0;
  }
  .qb-header h2 {
    font-size: 23px;
  }
  .qb-grid,
  .qb-grid-2,
  .qb-embedded .qb-grid {
    grid-template-columns: 1fr;
  }
  .qb-tabs button {
    padding: 8px 12px;
  }
}
</style>
