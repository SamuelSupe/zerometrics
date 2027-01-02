<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData, withBase } from 'vitepress'

defineProps<{ embedded?: boolean }>()

const { lang } = useData()
const isEn = computed(() => lang.value.startsWith('en'))

type SuiteKey = 'tsdb' | 'agent'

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

type AgentMetricCard = {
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

type AgentBench = {
  id: string
  label: string
  subtitle: string
  workload: string
  summaryCards: { label: string; strong: string; small: string }[]
  metrics: AgentMetricCard[]
  honestNote: string
}

// Verified bare-metal numbers: ZeroMetrics 0.8.0 (490faf7) vs VictoriaMetrics v1.159.0 on unmodified ninedb-bench.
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
        v08Delta: 'Cold -15.9% (508.9 → 428.0 ms) · Warm -20.0% (289.5 → 231.5 ms) · Q86 42.1 ms (-48.7%) · RSS -117.4 MiB',
        oracleZm: '160 / 160 semantic parity (0 real diffs)',
        oracleVm: '106 / 160 semantic parity (54 real diffs)',
        oracleNote: 'Combined across medium + 500k vs live Prometheus 3.17.0; Prometheus skipped at 1.14m',
        ioUring: 'Core-aware io_uring waves + MIN2 64-pt byte-budgeted pages; fallbacks=0; cold syscr -95.6%',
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
        v08Delta: 'Cold 8.18× vs VM · Warm 13.24× vs VM · Disk 2.106 B/s (-43.4% vs VM)',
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
        v08Delta: 'Cold -16.3% (335.4 → 280.6 ms) · Cold P99 26.2 ms (-45.0%) · Warm 53.4 ms (9.14× vs VM)',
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
        v08Delta: '冷查 -15.9%（508.9 → 428.0 ms）· 热查 -20.0%（289.5 → 231.5 ms）· Q86 42.1 ms（-48.7%）· 峰值 RSS -117.4 MiB',
        oracleZm: '160 / 160 语义一致（0 实质偏差）',
        oracleVm: '106 / 160 语义一致（54 项实质偏差）',
        oracleNote: '两档（medium + 500k）对 live Prometheus 3.17.0 合计；1.14m 未跑 Prometheus',
        ioUring: '核心感知 io_uring 预取波次 + MIN2 64 点字节预算页；fallbacks=0；冷读 syscr -95.6%',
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
        v08Delta: '冷查 8.18× vs VM · 热查 13.24× vs VM · 占盘 2.106 B/s（较 VM 省 43.4%）',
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
        v08Delta: '冷查 -16.3%（335.4 → 280.6 ms）· 冷查 P99 26.2 ms（-45.0%）· 热查 53.4 ms（9.14× vs VM）',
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

// Verified ZeroAgent 0.8.0 (a95e0e1, 4 threads) vs vmagent-prod v1.159.0 benchmarks.
const agentBenches = computed<AgentBench[]>(() => isEn.value
  ? [
      {
        id: 'pull-50k',
        label: 'Bench 1 · 50k/s Pull',
        subtitle: 'Prometheus scrape → Remote Write',
        workload: '50k samples/s sustained scrape · 4 worker threads · RW v1 Snappy & RW v2 Zstd vs vmagent-prod v1.159.0',
        metrics: [
          {
            key: 'wire',
            name: 'Wire Bandwidth',
            unit: 'B/sample',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 19.7× less',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 0.87 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 5.77 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.27 },
            ],
          },
          {
            key: 'rss',
            name: 'Peak RSS Memory',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA -39% to -47%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 46.35 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 52.96 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 86.68 },
            ],
          },
          {
            key: 'ready',
            name: 'Cold Startup WaitReady',
            unit: 'ms',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA 1.7×–3.3× faster',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 13.6 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 26.7 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 44.3 },
            ],
          },
          {
            key: 'tput',
            name: 'Sustained Pull Rate',
            unit: 's/s',
            direction: 'Target 50k/s parity',
            lowerIsBetter: false,
            digits: 0,
            badgeText: 'Target Parity',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 50712 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 50493 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 50686 },
            ],
          },
          {
            key: 'binary',
            name: 'Binary Footprint',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA -45% smaller',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (pure zm-core)', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
          {
            key: 'cpu',
            name: 'Process CPU Time',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 2.0× lower',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 2.23 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 2.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.10 },
            ],
          },
        ],
        summaryCards: [
          { label: 'Wire Compression Win', strong: '19.7× less WAN traffic', small: 'RW v2 symbols + Zstd: 0.87 B/s vs vmagent 17.27 B/s' },
          { label: 'Memory Efficiency', strong: '46.35–52.96 vs 86.68 MiB', small: '39%–47% lower RSS with zero GC pauses' },
          { label: 'Binary & Cold Boot', strong: '11.52 MiB (-45%) · 13.6 ms', small: 'Standalone zm-core binary starts up to 3.3× faster' },
        ],
        honestNote: 'vmagent uses less process CPU on the 50k/s Pull run (1.10s vs ZeroAgent 2.23–2.28s); ZeroAgent wins decisively on wire bandwidth (19.7× less with RW v2 Zstd), peak RSS (-39%–47%), WaitReady, and binary size (-45%).',
      },
      {
        id: 'push-16c',
        label: 'Bench 2 · Push 16c×2k',
        subtitle: 'High-concurrency Remote Write fan-in',
        workload: '16 concurrent push clients × 2,000 samples/batch · 4 worker threads · RW v1 Snappy & RW v2 Zstd vs vmagent-prod v1.159.0',
        metrics: [
          {
            key: 'rss',
            name: 'Peak RSS Memory',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 3.7×–4.4× lower',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 28.00 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 33.25 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 123.93 },
            ],
          },
          {
            key: 'wire',
            name: 'Outbound Wire Bandwidth',
            unit: 'B/sample',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 2.75× less',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 7.05 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 19.43 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 19.36 },
            ],
          },
          {
            key: 'tput',
            name: 'Peak Push Throughput',
            unit: 'M/s',
            direction: 'Higher is better',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'vmagent 1.73× faster',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 5.81 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 5.69 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 10.04 },
            ],
          },
          {
            key: 'binary',
            name: 'Binary Footprint',
            unit: 'MiB',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA -45% smaller',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (pure zm-core)', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
        ],
        summaryCards: [
          { label: 'RSS Under Push Load', strong: '28.00–33.25 vs 123.93 MiB', small: '3.7×–4.4× lower memory footprint at 5.7M–5.8M samples/s' },
          { label: 'WAN Egress Savings', strong: '7.05 vs 19.36 B/sample', small: '2.75× lower outbound traffic using RW v2 + Zstd' },
          { label: 'Throughput Trade-Off', strong: '5.81M vs 10.04M samples/s', small: 'vmagent leads raw synthetic push ceiling; ZeroAgent trades peak for 4.4× lower RSS' },
        ],
        honestNote: 'vmagent reaches higher peak synthetic Push throughput (10.04M vs ZeroAgent 5.81M/5.69M samples/s); ZeroAgent stays at 28.00–33.25 MiB RSS (3.7×–4.4× lower than vmagent 123.93 MiB) and cuts egress wire bytes by 2.75× with RW v2 Zstd.',
      },
      {
        id: 'outage-4s',
        label: 'Bench 3 · 4s Outage',
        subtitle: '200k/s push with 4s backend outage',
        workload: '200k samples/s sustained push · 4-second full downstream outage · 1.398M total samples · 0 lost',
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 1.000, note: '<1ms net' },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 1.000, note: '<1ms net' },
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 19.77 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 21.61 },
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 5.85 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 16.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.30 },
            ],
          },
          {
            key: 'cpu',
            name: 'Process CPU Time',
            unit: 's',
            direction: 'Lower is better',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 1.5× lower',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 1.53 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 1.59 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.05 },
            ],
          },
        ],
        summaryCards: [
          { label: 'Durability & Completeness', strong: '1.398M delivered · 0 lost', small: 'ZMSPOOL1 CRC32 frames + explicit ack/nack semantics' },
          { label: 'Outage Recovery Speed', strong: '1.000s total (<1ms net)', small: '3.1× faster total recovery vs vmagent 3.13s (2.13s net)' },
          { label: 'Memory & Disk Spool', strong: '19.77 MiB RSS · 5.85 MiB spool', small: '4.5× lower RSS and 3.0× smaller disk buffer vs vmagent' },
        ],
        honestNote: 'vmagent uses slightly less CPU during the outage run (1.05s vs ZeroAgent 1.53–1.59s); ZeroAgent drains 3.1× faster (1.000s total / <1ms net vs 3.13s / 2.13s net) with 0 samples lost, 4.1×–4.5× lower RSS, and 3.0× smaller disk spool.',
      },
    ]
  : [
      {
        id: 'pull-50k',
        label: 'Bench 1 · 50k/s Pull',
        subtitle: 'Prometheus 抓取 → Remote Write',
        workload: '5 万样本/秒持续抓取 · 4 线程 · ZeroAgent RW v1 Snappy & RW v2 Zstd 对比 vmagent-prod v1.159.0',
        metrics: [
          {
            key: 'wire',
            name: '网络线缆带宽',
            unit: 'B/样本',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 省 19.7×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 0.87 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 5.77 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.27 },
            ],
          },
          {
            key: 'rss',
            name: '峰值 RSS 内存',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 低 39%–47%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 46.35 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 52.96 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 86.68 },
            ],
          },
          {
            key: 'ready',
            name: '冷启动 WaitReady',
            unit: 'ms',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 1,
            badgeText: 'ZA 快 1.7×–3.3×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 13.6 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 26.7 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 44.3 },
            ],
          },
          {
            key: 'tput',
            name: '稳态拉取吞吐',
            unit: 's/s',
            direction: '50k/s 稳态达标',
            lowerIsBetter: false,
            digits: 0,
            badgeText: '满速达标',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 50712 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 50493 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 50686 },
            ],
          },
          {
            key: 'binary',
            name: '二进制体积',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 减小 45%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8（纯 zm-core）', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
          {
            key: 'cpu',
            name: '进程 CPU 耗时',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 低 2.0×',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 2.23 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 2.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.10 },
            ],
          },
        ],
        summaryCards: [
          { label: '跨机房带宽节省', strong: '19.7× 更低线缆流量', small: 'RW v2 符号表 + Zstd：0.87 vs vmagent 17.27 B/样本' },
          { label: '内存占用优势', strong: '46.35–52.96 vs 86.68 MiB', small: 'RSS 降低 39%–47%，纯 Rust 无 GC 抖动' },
          { label: '体积与启动速度', strong: '11.52 MiB（-45%）· 13.6 ms', small: '仅依赖 zm-core，冷启动快达 3.3×' },
        ],
        honestNote: '50k/s Pull 场景下 vmagent 的 CPU 耗时更低（1.10s vs ZeroAgent 2.23–2.28s）；ZeroAgent 在传输带宽（RW v2 Zstd 低 19.7×）、峰值 RSS（低 39%–47%）、WaitReady 与二进制体积（-45%）大幅领先。',
      },
      {
        id: 'push-16c',
        label: 'Bench 2 · Push 16c×2k',
        subtitle: '高并发 Remote Write 推送汇聚',
        workload: '16 并发推送客户端 × 2,000 样本/批 · 4 线程 · ZeroAgent RW v1/v2 对比 vmagent-prod v1.159.0',
        metrics: [
          {
            key: 'rss',
            name: '峰值 RSS 内存',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 低 3.7×–4.4×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 28.00 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 33.25 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 123.93 },
            ],
          },
          {
            key: 'wire',
            name: '出口网络带宽',
            unit: 'B/样本',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA v2 Zstd 省 2.75×',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 7.05 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 19.43 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 19.36 },
            ],
          },
          {
            key: 'tput',
            name: '峰值 Push 吞吐',
            unit: 'M/s',
            direction: '越高越好',
            lowerIsBetter: false,
            digits: 2,
            badgeText: 'vmagent 快 1.73×',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 5.81 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 5.69 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 10.04 },
            ],
          },
          {
            key: 'binary',
            name: '二进制体积',
            unit: 'MiB',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'ZA 减小 45%',
            zaWins: true,
            rows: [
              { label: 'ZeroAgent 0.8（纯 zm-core）', cls: 'za-v2', value: 11.52 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 20.93 },
            ],
          },
        ],
        summaryCards: [
          { label: '高并发内存优势', strong: '28.00–33.25 vs 123.93 MiB', small: '在 5.7M–5.8M/s 吞吐下内存低 3.7×–4.4×' },
          { label: '出口带宽压缩', strong: '7.05 vs 19.36 B/样本', small: 'RW v2 + Zstd 出口带宽节省 2.75×' },
          { label: '吞吐边界说明', strong: '5.81M vs 10.04M 样本/秒', small: 'vmagent 合成极限 Push 吞吐更高；ZeroAgent 内存占用低 4.4×' },
        ],
        honestNote: '极限合成 Push 吞吐场景中 vmagent 领先（10.04M vs ZeroAgent 5.81M/5.69M s/s）；ZeroAgent 峰值 RSS 仅 28.00–33.25 MiB（比 vmagent 123.93 MiB 低 3.7×–4.4×），且 RW v2 Zstd 出口流量低 2.75×。',
      },
      {
        id: 'outage-4s',
        label: 'Bench 3 · 4s 断网缓冲',
        subtitle: '200k/s 推送期间后端断网 4 秒',
        workload: '20 万样本/秒持续推送 · 后端断网 4 秒 · 合计 139.8 万样本 · 0 丢失',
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 1.000, note: '净 <1ms' },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 1.000, note: '净 <1ms' },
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 19.77 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 21.61 },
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
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 5.85 },
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 16.28 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 17.30 },
            ],
          },
          {
            key: 'cpu',
            name: '进程 CPU 耗时',
            unit: 's',
            direction: '越低越好',
            lowerIsBetter: true,
            digits: 2,
            badgeText: 'vmagent 低 1.5×',
            zaWins: false,
            rows: [
              { label: 'ZeroAgent 0.8 (RW v1 Snappy)', cls: 'za-v1', value: 1.53 },
              { label: 'ZeroAgent 0.8 (RW v2 Zstd)', cls: 'za-v2', value: 1.59 },
              { label: 'vmagent-prod v1.159.0', cls: 'vm', value: 1.05 },
            ],
          },
        ],
        summaryCards: [
          { label: '端到端零丢失', strong: '139.8 万交付 · 0 丢失', small: 'ZMSPOOL1 逐帧 CRC32 校验 + 显式 ack/nack 确认' },
          { label: '恢复排空速度', strong: '总耗时 1.000s（净 <1ms）', small: '总恢复快 3.1×（vmagent 总 3.13s / 净 2.13s）' },
          { label: '内存与落盘缓冲', strong: '19.77 MiB RSS · 5.85 MiB 缓冲', small: 'RSS 低 4.5×，RW v2 Zstd 磁盘缓冲小 3.0×' },
        ],
        honestNote: '断网演练中 vmagent 的 CPU 耗时略低（1.05s vs ZeroAgent 1.53–1.59s）；ZeroAgent 实现 139.8 万样本 0 丢失、恢复排空快 3.1×（总 1.000s / 净 <1ms vs 3.13s / 2.13s）、峰值 RSS 低 4.1×–4.5× 且磁盘缓冲小 3.0×。',
      },
    ]
)

const ui = computed(() => isEn.value
  ? {
      heading: 'ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 Bare-Metal Benchmarks',
      leadTsdb: 'ZeroMetrics 0.8.0 (490faf7) vs VictoriaMetrics v1.159.0 on unmodified ninedb-bench with real drop_caches before every cold query category.',
      leadAgent: 'ZeroAgent 0.8.0 (a95e0e1, 4 threads) vs vmagent-prod v1.159.0 across Pull (50k/s), Push (16c×2k), and 4s Backend Outage (@200k/s).',
      suiteTsdb: 'TSDB · ZeroMetrics 0.8 vs VictoriaMetrics',
      suiteAgent: 'Collector · ZeroAgent 0.8 vs vmagent',
      suiteAria: 'Select benchmark suite',
      fullLinkText: 'View full benchmark',
      fullLinkUrl: '/en/benchmarks.html',
      pdfText: 'Download PDF Report',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      tabsAria: 'Select benchmark scenario',
      metaRuns: '8 writers · median of 3 runs',
      v08Label: 'v0.8.0 (490faf7) Verified Gains',
      oracleLabel: 'Prometheus 3.17.0 Oracle Correctness',
      ioUringLabel: 'Native Linux io_uring & Adaptive MIN2',
      honestLabel: 'Honest Trade-Offs: ',
    }
  : {
      heading: 'ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 裸机实测对比',
      leadTsdb: 'ZeroMetrics 0.8.0（490faf7）对比 VictoriaMetrics v1.159.0：未修改 ninedb-bench 套件，每次冷查前真实 drop_caches。',
      leadAgent: 'ZeroAgent 0.8.0（a95e0e1，4 线程）对比 vmagent-prod v1.159.0：覆盖 50k/s Pull、16c×2k Push 与 200k/s 4 秒断网缓冲。',
      suiteTsdb: 'TSDB · ZeroMetrics 0.8 vs VictoriaMetrics',
      suiteAgent: '采集代理 · ZeroAgent 0.8 vs vmagent',
      suiteAria: '选择对比测试套件',
      fullLinkText: '查看全量对比',
      fullLinkUrl: '/benchmarks.html',
      pdfText: '下载 PDF 对比报告',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      tabsAria: '选择测试场景',
      metaRuns: '8 写线程 · 3 轮中位数',
      v08Label: 'v0.8.0（490faf7）实测跃升',
      oracleLabel: 'Prometheus 3.17.0 Oracle 正确性',
      ioUringLabel: '原生 Linux io_uring 与自适应 MIN2',
      honestLabel: '客观边界说明：',
    }
)

const engines = ['ZeroMetrics 0.8.0', 'VictoriaMetrics v1.159.0'] as const
const activeSuite = ref<SuiteKey>('tsdb')
const selectedScaleId = ref<string>('highcard-1.14m')
const selectedAgentId = ref<string>('pull-50k')

const selectedScale = computed(() => scales.value.find(item => item.id === selectedScaleId.value) ?? scales.value[0])
const selectedAgent = computed(() => agentBenches.value.find(item => item.id === selectedAgentId.value) ?? agentBenches.value[0])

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
          <p class="qb-lead">{{ activeSuite === 'tsdb' ? ui.leadTsdb : ui.leadAgent }}</p>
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
              v-for="item in agentBenches"
              :key="item.id"
              type="button"
              :aria-pressed="selectedAgent.id === item.id"
              @click="selectedAgentId = item.id"
            >
              <strong>{{ item.label }}</strong>
              <span>{{ item.subtitle }}</span>
            </button>
          </div>
          <div class="qb-meta">
            <span>{{ selectedAgent.workload }}</span>
          </div>
        </div>

        <div aria-live="polite" aria-atomic="true">
          <div class="qb-grid" :class="selectedAgent.metrics.length === 4 ? 'qb-grid-2' : ''">
            <figure v-for="metric in selectedAgent.metrics" :key="metric.key" class="qb-card">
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
            <div v-for="card in selectedAgent.summaryCards" :key="card.label" class="qb-summary-cell">
              <span class="qb-sum-label">{{ card.label }}</span>
              <strong>{{ card.strong }}</strong>
              <small>{{ card.small }}</small>
            </div>
          </div>

          <p class="qb-honest">
            <strong>{{ ui.honestLabel }}</strong>{{ selectedAgent.honestNote }}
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
