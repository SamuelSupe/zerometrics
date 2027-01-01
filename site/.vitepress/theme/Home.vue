<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import SeriesPlot from './SeriesPlot.vue'
import QueryBench from './QueryBench.vue'
import './home.css'

const { lang } = useData()
const isEn = computed(() => lang.value.startsWith('en'))

const copy = computed(() => isEn.value
  ? {
      pillText: 'v0.7.0 Released · Native io_uring + 13.00× Faster 1.14M Cold Queries',
      pillUrl: '/en/benchmarks.html',
      subtitle: 'High-Performance Multi-Tenant Time-Series Database',
      leadBefore: 'Built in Rust with native Linux ',
      leadAfter: ' and 61 statically verified Zerolang kernels. Ingest Prometheus and OpenTelemetry, and query standalone nodes or distributed clusters through one 0-ULP PromQL interface.',
      ctaPrimary: 'Quick Start',
      ctaPrimaryUrl: '/en/start.html',
      ctaBench: 'vs VictoriaMetrics',
      ctaBenchUrl: '/en/benchmarks.html',
      ctaDeploy: 'Deploy & Packaging',
      ctaDeployUrl: '/en/deploy.html',
      kpiAria: 'v0.7.0 verified benchmark highlights',
      topicsAria: 'Explore ZeroMetrics',
      manualsTitle: 'Deploy & Operations',
      allDocsText: 'Browse all docs',
      allDocsUrl: '/en/guide.html',
      homeUrl: '/en/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      pdfText: 'Full PDF Benchmark Report',
      downloadText: 'Download v0.7.0',
    }
  : {
      pillText: 'v0.7.0 发布 · 原生 io_uring + 百万序列冷查 13.00×',
      pillUrl: '/benchmarks.html',
      subtitle: '高性能多租户时序数据库',
      leadBefore: '用 Rust 构建，内置原生 Linux ',
      leadAfter: ' 与 61 个静态验证 Zerolang 内核。支持 Prometheus 与 OpenTelemetry 写入，从单机到分布式集群共用一套 PromQL 接口。',
      ctaPrimary: '快速开始',
      ctaPrimaryUrl: '/start.html',
      ctaBench: '与 VictoriaMetrics 对比',
      ctaBenchUrl: '/benchmarks.html',
      ctaDeploy: '运维打包部署',
      ctaDeployUrl: '/deploy.html',
      kpiAria: 'v0.7.0 实测关键指标',
      topicsAria: '了解 ZeroMetrics',
      manualsTitle: '部署与运维',
      allDocsText: '浏览全部文档',
      allDocsUrl: '/guide.html',
      homeUrl: '/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      pdfText: 'PDF 完整对比报告',
      downloadText: '下载 v0.7.0',
    }
)

const highlights = computed(() => isEn.value
  ? [
      { value: '13.00×', label: '1.14M Cold Query Speedup', note: '508.9 ms vs VM 6,617.7 ms' },
      { value: '16.92×', label: '1.14M Uncached Warm', note: '289.5 ms vs VM 4,898.9 ms' },
      { value: '1.84×–2.27×', label: 'Bare-Metal Ingest Lead', note: '7.46M–11.72M samples/s' },
      { value: '-43.4%', label: 'High-Card Storage Savings', note: '500k: 2.106 vs 3.720 B/s' },
      { value: '160 / 160', label: 'Prometheus 3.17 Parity', note: '0 real diffs vs VM 54 diffs' },
      { value: 'io_uring', label: 'Native Linux Async I/O', note: 'Cold read syscalls -95.6% to -97.6%' },
    ]
  : [
      { value: '13.00×', label: '1.14M 序列冷查提速', note: '508.9 ms vs VM 6,617.7 ms' },
      { value: '16.92×', label: '1.14M 无缓存热查', note: '289.5 ms vs VM 4,898.9 ms' },
      { value: '1.84×–2.27×', label: '裸机写入吞吐领先', note: '7.46M–11.72M samples/s' },
      { value: '-43.4%', label: '高基数存储空间节省', note: '500k: 2.106 vs 3.720 B/s' },
      { value: '160 / 160', label: 'Prometheus 3.17 语义一致', note: '0 实质偏差 vs VM 54 项偏差' },
      { value: 'io_uring', label: '原生 Linux 异步 I/O', note: '冷读系统调用减少 95.6%–97.6%' },
    ]
)

const topics = computed(() => isEn.value
  ? [
      {
        title: 'Native PromQL · 0-ULP Parity', url: '/en/promql.html',
        desc: 'Unified SoA vectorized engine executes PromQL natively with 160/160 semantic parity against Prometheus 3.17.0 (0 real diffs)—reuse existing Grafana dashboards out of the box.',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: 'Native io_uring & Compact Columnar Storage', url: '/en/benchmarks.html',
        desc: 'ZMSEG007 block encoding, ZMPS0003 persistent postings/Trigram index, and pure-libc io_uring double-buffered prefetch accelerate million-series cold queries and cut high-cardinality storage.',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: 'Production Packaging & Clusters', url: '/en/deploy.html',
        desc: 'Ships with one-line install script, Debian .deb, RHEL .rpm, Docker Compose, and Kubernetes Helm v3 Chart—scaling smoothly to Shared Nothing multi-tenant clusters.',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
    ]
  : [
      {
        title: '原生 PromQL · 0-ULP 一致性', url: '/promql.html',
        desc: '统一 SoA 向量化引擎原生执行 PromQL，160/160 语义对齐 Prometheus 3.17.0（0 实质偏差），直接复用现有 Grafana 看板。',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: '原生 io_uring 与紧凑列存', url: '/benchmarks.html',
        desc: 'ZMSEG007 块编码、ZMPS0003 持久化倒排/Trigram 与纯 libc io_uring 双缓冲预取，百万序列冷查与高基数存储全面提速。',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: '开箱即用的运维打包与集群', url: '/deploy.html',
        desc: '提供一键脚本、Debian .deb、RHEL .rpm、Docker Compose 与 Kubernetes Helm v3 Chart，平滑扩展至 Shared Nothing 多租户集群。',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
    ]
)

const handbook = computed(() => isEn.value
  ? [
      { url: '/en/deploy.html', text: 'Deployment & Packaging (Script / .deb / .rpm / Docker / Helm)' },
      { url: '/en/benchmarks.html', text: 'ZeroMetrics 0.7.0 vs VictoriaMetrics Full Benchmark' },
      { url: '/en/docs/operations.html', text: 'Standalone Configuration, io_uring Tuning & Monitoring' },
      { url: '/en/docs/cluster.html', text: 'Shared Nothing Cluster Deployment & Replica Repair' },
      { url: '/en/docs/tenancy.html', text: 'Multi-Tenant Quotas & Hot/Cold Object Storage Tiering' },
      { url: '/en/connect.html', text: 'Connect Prometheus / OTLP & Grafana Dashboards' },
      { url: '/en/docs/queries.html', text: 'Slow Query Diagnostics & Resource Governance' },
      { url: '/en/docs/upgrade.html', text: 'Rolling Upgrades, Migration & Rollback' },
    ]
  : [
      { url: '/deploy.html', text: '运维打包与部署（脚本 / .deb / .rpm / Docker / Helm）' },
      { url: '/benchmarks.html', text: 'ZeroMetrics 0.7.0 vs VictoriaMetrics 全量对比' },
      { url: '/docs/operations.html', text: '单机配置、io_uring 调优与监控' },
      { url: '/docs/cluster.html', text: '部署 Shared Nothing 集群与修复副本' },
      { url: '/docs/tenancy.html', text: '多租户配额与冷热对象存储分层' },
      { url: '/connect.html', text: '接入 Prometheus / OTLP 与 Grafana 看板' },
      { url: '/docs/queries.html', text: '排查慢查询与资源治理' },
      { url: '/docs/upgrade.html', text: '滚动升级、迁移与回退' },
    ]
)
</script>

<template>
  <main class="landing">
    <section class="intro">
      <div class="wrap hero">
        <div class="hero-copy">
          <div class="release-pill">
            <a :href="withBase(copy.pillUrl)">{{ copy.pillText }}</a>
          </div>
          <h1>ZeroMetrics</h1>
          <h2>{{ copy.subtitle }}</h2>
          <p>{{ copy.leadBefore }}<code>io_uring</code>{{ copy.leadAfter }}</p>
          <div class="hero-actions">
            <a class="action primary" :href="withBase(copy.ctaPrimaryUrl)">
              {{ copy.ctaPrimary }} <span class="vpi-arrow-right" aria-hidden="true" />
            </a>
            <a class="action secondary" :href="withBase(copy.ctaBenchUrl)">
              {{ copy.ctaBench }}
            </a>
            <a class="action secondary" :href="withBase(copy.ctaDeployUrl)">
              {{ copy.ctaDeploy }}
            </a>
          </div>
        </div>
        <div class="visual">
          <SeriesPlot />
        </div>
      </div>
    </section>
    <section class="kpi-strip" :aria-label="copy.kpiAria">
      <div class="wrap kpi-grid">
        <div v-for="item in highlights" :key="item.label" class="kpi-item">
          <strong>{{ item.value }}</strong>
          <span>{{ item.label }}</span>
          <small>{{ item.note }}</small>
        </div>
      </div>
    </section>
    <section class="topics" :aria-label="copy.topicsAria">
      <div class="wrap topic-grid">
        <a v-for="topic in topics" :key="topic.title" :href="withBase(topic.url)">
          <svg viewBox="0 0 24 24" aria-hidden="true"><path :d="topic.icon" /></svg>
          <h3>{{ topic.title }} <span class="vpi-arrow-right" aria-hidden="true" /></h3>
          <p>{{ topic.desc }}</p>
        </a>
      </div>
    </section>
    <QueryBench />
    <section class="manuals wrap">
      <div>
        <h2>{{ copy.manualsTitle }}</h2>
        <a class="text-link" :href="withBase(copy.allDocsUrl)">{{ copy.allDocsText }} <span class="vpi-arrow-right" aria-hidden="true" /></a>
      </div>
      <div class="handbook">
        <a v-for="entry in handbook" :key="entry.url" :href="withBase(entry.url)">{{ entry.text }}</a>
      </div>
    </section>
  </main>
  <footer class="home-footer">
    <div class="wrap">
      <a class="wordmark" :href="withBase(copy.homeUrl)"><img :src="withBase('/logo.svg')" alt="" width="25" height="25" /> ZeroMetrics</a>
      <a :href="withBase(copy.pdfUrl)" target="_blank" rel="noopener">{{ copy.pdfText }}</a>
      <a href="https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0">{{ copy.downloadText }}</a>
      <a href="https://github.com/SamuelSupe/zerometrics">GitHub</a>
    </div>
  </footer>
</template>
