<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData, withBase } from 'vitepress'

defineProps<{ embedded?: boolean }>()

const { lang } = useData()
const isEn = computed(() => lang.value.startsWith('en'))

type MetricDef = {
  key: 'cold' | 'nocacheWarm' | 'cachedWarm' | 'ingest' | 'storageBps' | 'coldRss'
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
  storageMib: [string, string]
  coldRss: [number, number]
  wltCold: string
  wltNoCache: string
  oracleZm: string
  oracleVm: string
  oracleNote: string
  ioUring: string
  honestNote: string
}

// 100% verified numbers from fresh bare-metal unmodified ninedb-bench (ninedb_vs_vm_fresh.json, main @ c5ef068).
const scales = computed<ScaleBench[]>(() => isEn.value
  ? [
      {
        id: 'highcard-1.14m',
        label: 'highcard-1.14m',
        subtitle: '1.14M series · 92 queries',
        series: '1,138,820 series (300k UHC + 800k ephemeral)',
        samples: '42.93M samples',
        queries: 92,
        cold: [508.9, 6617.7],
        nocacheWarm: [289.5, 4898.9],
        cachedWarm: [66.6, 3571.6],
        ingest: [7.46, 4.05],
        storageBps: [3.901, 6.556],
        storageMib: ['159.7 MiB', '268.4 MiB'],
        coldRss: [790.6, 1038.7],
        wltCold: '91W / 1L / 0T',
        wltNoCache: '85W / 5L / 2T',
        oracleZm: '160 / 160 semantic parity (0 real diffs)',
        oracleVm: '106 / 160 semantic parity (54 real diffs)',
        oracleNote: 'Combined across medium + 500k vs live Prometheus 3.17.0; Prometheus skipped at 1.14m',
        ioUring: '1,075 submissions / 410 enters (2.62×), fallbacks=0; cold syscr 131 vs 3,007 (-95.6%)',
        honestNote: 'At 1.14M scale ZM leads across speed, disk, and all three RSS states; VM is slightly faster on cold restart WaitReady P50 (103.8 ms vs 133.2 ms).',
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
        storageMib: ['115.3 MiB', '203.7 MiB'],
        coldRss: [722.3, 466.0],
        wltCold: '90W / 1L / 1T',
        wltNoCache: '87W / 5L / 0T',
        oracleZm: '88 / 92 exact · 92 / 92 semantic (0 real diffs)',
        oracleVm: '53 / 92 exact · 57 / 92 semantic (35 real diffs)',
        oracleNote: 'All 4 ZM diffs are non-deterministic topk ties or limit=1000 truncation order',
        ioUring: '1,283 submissions / 360 enters (3.56×), fallbacks=0; cold syscr 134 vs 3,340 (-96.0%)',
        honestNote: 'VM achieves lower query peak RSS here (Cold 466.0 vs 722.3 MiB, NoCache-Warm 783.3 vs 989.5 MiB) and slightly faster Flush+Compact (1.70s vs 1.77s); ZM uses less ingest RSS (1,159.8 vs 1,352.3 MiB).',
      },
      {
        id: 'medium',
        label: 'medium',
        subtitle: '78.6k series · 68 queries',
        series: '78,622 series',
        samples: '58.81M samples',
        queries: 68,
        cold: [335.4, 847.4],
        nocacheWarm: [56.1, 487.9],
        cachedWarm: [23.8, 198.9],
        ingest: [11.72, 6.00],
        storageBps: [1.921, 1.725],
        storageMib: ['107.8 MiB', '96.8 MiB'],
        coldRss: [357.0, 160.5],
        wltCold: '64W / 3L / 1T',
        wltNoCache: '66W / 2L / 0T',
        oracleZm: '68 / 68 exact match (0 diffs)',
        oracleVm: '48 / 68 exact · 49 / 68 semantic (19 real diffs)',
        oracleNote: 'Point-by-point verification across all 68 queries against live Prometheus 3.17.0',
        ioUring: '1,477 submissions / 392 enters (3.77×), fallbacks=0; cold syscr 54 vs 2,232 (-97.6%)',
        honestNote: 'At medium cardinality VM leads in static disk size (1.725 vs 1.921 B/s) and peak RSS across all three states (Ingest 818.3 / Cold 160.5 / Unc-W 261.4 MiB); ZM leads in all 13/13 query categories and ingest throughput.',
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
        cold: [508.9, 6617.7],
        nocacheWarm: [289.5, 4898.9],
        cachedWarm: [66.6, 3571.6],
        ingest: [7.46, 4.05],
        storageBps: [3.901, 6.556],
        storageMib: ['159.7 MiB', '268.4 MiB'],
        coldRss: [790.6, 1038.7],
        wltCold: '91 胜 / 1 负 / 0 平',
        wltNoCache: '85 胜 / 5 负 / 2 平',
        oracleZm: '160 / 160 语义一致（0 实质偏差）',
        oracleVm: '106 / 160 语义一致（54 项实质偏差）',
        oracleNote: '两档（medium + 500k）对 live Prometheus 3.17.0 合计；1.14m 未跑 Prometheus',
        ioUring: '1,075 次提交 / 410 次 enter（2.62×），fallbacks=0；冷读 syscr 131 vs 3,007（-95.6%）',
        honestNote: '此规模下 ZM 在速度、存储与三态 RSS 全面领先；冷重启 WaitReady P50 为 VM 略快（103.8 ms vs 133.2 ms）。',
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
        storageMib: ['115.3 MiB', '203.7 MiB'],
        coldRss: [722.3, 466.0],
        wltCold: '90 胜 / 1 负 / 1 平',
        wltNoCache: '87 胜 / 5 负 / 0 平',
        oracleZm: '88 / 92 精确 · 92 / 92 语义（0 实质偏差）',
        oracleVm: '53 / 92 精确 · 57 / 92 语义（35 项实质偏差）',
        oracleNote: 'ZM 的 4 项差异均为 topk 等值并列或 limit=1000 截断序',
        ioUring: '1,283 次提交 / 360 次 enter（3.56×），fallbacks=0；冷读 syscr 134 vs 3,340（-96.0%）',
        honestNote: 'VM 在此规模的查询峰值 RSS（Cold 466.0 vs 722.3 MiB，NoCache-Warm 783.3 vs 989.5 MiB）与 Flush+Compact（1.70s vs 1.77s）更低；ZM 写入 RSS 更低（1,159.8 vs 1,352.3 MiB）。',
      },
      {
        id: 'medium',
        label: 'medium',
        subtitle: '7.86 万序列 · 68 查询',
        series: '78,622 条序列',
        samples: '5,881 万样本',
        queries: 68,
        cold: [335.4, 847.4],
        nocacheWarm: [56.1, 487.9],
        cachedWarm: [23.8, 198.9],
        ingest: [11.72, 6.00],
        storageBps: [1.921, 1.725],
        storageMib: ['107.8 MiB', '96.8 MiB'],
        coldRss: [357.0, 160.5],
        wltCold: '64 胜 / 3 负 / 1 平',
        wltNoCache: '66 胜 / 2 负 / 0 平',
        oracleZm: '68 / 68 精确一致（0 偏差）',
        oracleVm: '48 / 68 精确 · 49 / 68 语义（19 项实质偏差）',
        oracleNote: '对 live Prometheus 3.17.0 逐点比对全部 68 条查询',
        ioUring: '1,477 次提交 / 392 次 enter（3.77×），fallbacks=0；冷读 syscr 54 vs 2,232（-97.6%）',
        honestNote: '中等基数下 VM 在静态占盘（1.725 vs 1.921 B/s）及三态峰值 RSS（Ingest 818.3 / Cold 160.5 / Unc-W 261.4 MiB）领先；ZM 在 13/13 全部查询类别与写入吞吐领先。',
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
      { key: 'coldRss', name: 'Cold Peak RSS', unit: 'MiB', direction: 'Lower is better', lowerIsBetter: true, digits: 1 },
    ]
  : [
      { key: 'cold', name: '冷查询总耗时', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'nocacheWarm', name: '无缓存热查询', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'cachedWarm', name: '默认缓存热查询', unit: 'ms', direction: '越低越好', lowerIsBetter: true, digits: 1 },
      { key: 'ingest', name: '写入吞吐', unit: 'M/s', direction: '越高越好', lowerIsBetter: false, digits: 2 },
      { key: 'storageBps', name: '静态落盘存储', unit: 'B/样本', direction: '越低越好', lowerIsBetter: true, digits: 3 },
      { key: 'coldRss', name: '冷查峰值 RSS', unit: 'MiB', direction: '越低越好', lowerIsBetter: true, digits: 1 },
    ]
)

const ui = computed(() => isEn.value
  ? {
      headingBefore: 'Bare-Metal ',
      headingAfter: ' Head-to-Head',
      leadBefore: 'ZeroMetrics 0.7.0 (',
      leadMid: ') vs VictoriaMetrics v1.159.0 back-to-back on the same host, unmodified benchmark & queries, real ',
      leadAfter: ' before every cold query category.',
      fullLinkText: 'View full benchmark',
      fullLinkUrl: '/en/benchmarks.html',
      pdfText: 'Download 9-page PDF',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      tabsAria: 'Select benchmark scale',
      metaRuns: '8 writers · median of 3 runs',
      wltLabel: 'Per-Query Win / Loss / Tie (±5% band)',
      wltColdPrefix: 'Cold ',
      wltNoCachePrefix: 'Uncached warm: ',
      wltTotalSuffix: ' (252 total cold: 245W / 5L / 2T)',
      oracleLabel: 'Prometheus 3.17.0 Oracle Correctness',
      ioUringLabel: 'Native Linux io_uring Cold Telemetry',
      honestLabel: 'Honest Trade-Offs: ',
    }
  : {
      headingBefore: '裸机 ',
      headingAfter: ' 实测对比',
      leadBefore: 'ZeroMetrics 0.7.0（',
      leadMid: '）与 VictoriaMetrics v1.159.0 同机背靠背测试，未修改基准与查询，每次冷查前真实 ',
      leadAfter: '。',
      fullLinkText: '查看全量对比',
      fullLinkUrl: '/benchmarks.html',
      pdfText: '下载 9 页 PDF 报告',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      tabsAria: '选择基准规模',
      metaRuns: '8 写线程 · 3 轮中位数',
      wltLabel: '单查询胜负（±5% 容差）',
      wltColdPrefix: '冷查 ',
      wltNoCachePrefix: '无缓存热查：',
      wltTotalSuffix: '（全三档 252 题冷查 245W / 5L / 2T）',
      oracleLabel: 'Prometheus 3.17.0 Oracle 正确性',
      ioUringLabel: '原生 Linux io_uring 冷查遥测',
      honestLabel: '客观边界说明：',
    }
)

const engines = ['ZeroMetrics 0.7.0', 'VictoriaMetrics v1.159.0'] as const
const selectedId = ref<string>('highcard-1.14m')
const selected = computed(() => scales.value.find(item => item.id === selectedId.value) ?? scales.value[0])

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
  if (metric.key === 'coldRss') {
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

function barWidth(values: [number, number], idx: number) {
  const max = Math.max(values[0], values[1])
  if (max <= 0) return '0%'
  return `${Math.max(4, (values[idx] / max) * 100)}%`
}
</script>

<template>
  <section :class="embedded ? 'qb-embedded' : 'qb-section'">
    <div :class="embedded ? 'qb-inner' : 'wrap'">
      <div v-if="!embedded" class="qb-header">
        <div>
          <h2>{{ ui.headingBefore }}<code>ninedb-bench</code>{{ ui.headingAfter }}</h2>
          <p class="qb-lead">{{ ui.leadBefore }}<code>c5ef068</code>{{ ui.leadMid }}<code>drop_caches</code>{{ ui.leadAfter }}</p>
        </div>
        <div class="qb-links">
          <a class="qb-link" :href="withBase(ui.fullLinkUrl)">{{ ui.fullLinkText }} <span class="vpi-arrow-right" aria-hidden="true" /></a>
          <a class="qb-pdf" :href="withBase(ui.pdfUrl)" target="_blank" rel="noopener">{{ ui.pdfText }}</a>
        </div>
      </div>

      <div class="qb-controls">
        <div class="qb-tabs" role="group" :aria-label="ui.tabsAria">
          <button
            v-for="item in scales"
            :key="item.id"
            type="button"
            :aria-pressed="selected.id === item.id"
            @click="selectedId = item.id"
          >
            <strong>{{ item.label }}</strong>
            <span>{{ item.subtitle }}</span>
          </button>
        </div>
        <div class="qb-meta">
          <span>{{ selected.series }}</span>
          <span>·</span>
          <span>{{ selected.samples }}</span>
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
              <span class="qb-badge" :class="badgeFor(selected, metric).zmWins ? 'win' : 'vm-lead'">
                {{ badgeFor(selected, metric).text }}
              </span>
            </figcaption>
            <div v-for="(engine, i) in engines" :key="engine" class="qb-row" :class="i === 0 ? 'zm' : 'vm'">
              <div class="qb-reading">
                <span>{{ engine }}</span>
                <strong>
                  {{ fmt(selected[metric.key][i], metric.digits) }}
                  <small>{{ metric.unit }}</small>
                  <template v-if="metric.key === 'storageBps'">
                    <small class="qb-sub">({{ selected.storageMib[i] }})</small>
                  </template>
                </strong>
              </div>
              <div class="qb-track">
                <div class="qb-fill" :style="{ width: barWidth(selected[metric.key], i) }" />
              </div>
            </div>
          </figure>
        </div>

        <div class="qb-summary-strip">
          <div class="qb-summary-cell">
            <span class="qb-sum-label">{{ ui.wltLabel }}</span>
            <strong>{{ ui.wltColdPrefix }}{{ selected.wltCold }}</strong>
            <small>{{ ui.wltNoCachePrefix }}{{ selected.wltNoCache }}{{ ui.wltTotalSuffix }}</small>
          </div>
          <div class="qb-summary-cell">
            <span class="qb-sum-label">{{ ui.oracleLabel }}</span>
            <strong>ZM {{ selected.oracleZm }}</strong>
            <small>VM {{ selected.oracleVm }} · {{ selected.oracleNote }}</small>
          </div>
          <div class="qb-summary-cell">
            <span class="qb-sum-label">{{ ui.ioUringLabel }}</span>
            <strong>enabled = 1 · fallbacks = 0</strong>
            <small>{{ selected.ioUring }}</small>
          </div>
        </div>

        <p class="qb-honest">
          <strong>{{ ui.honestLabel }}</strong>{{ selected.honestNote }}
        </p>
      </div>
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
.qb-lead code {
  font-size: .9em;
  color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
  padding: 1px 6px;
  border-radius: 4px;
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

.qb-controls {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  flex-wrap: wrap;
  margin: 26px 0 18px;
}
.qb-embedded .qb-controls {
  margin-top: 0;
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
  margin-top: 13px;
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
.qb-row.zm .qb-fill {
  background: var(--vp-c-brand-3);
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
  .qb-embedded .qb-grid {
    grid-template-columns: 1fr;
  }
  .qb-tabs button {
    padding: 8px 12px;
  }
}
</style>
