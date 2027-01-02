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
      pillText: 'v0.8.0 Released · ZeroMetrics TSDB (15.5× Cold) + ZeroAgent 0.8 Collector',
      pillUrl: '/en/benchmarks.html',
      subtitle: 'High-Performance Multi-Tenant TSDB & Edge Collector Suite',
      leadBefore: 'Pure Rust with native Linux ',
      leadAfter: ' and 61 verified Zerolang kernels. Ship ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 with 0-ULP PromQL, built-in Web UI, Exemplars, Cardinality Limiter, Ambient IAM, OIDC/JWKS Label RBAC, and K8s Operator.',
      ctaPrimary: 'Quick Start',
      ctaPrimaryUrl: '/en/start.html',
      ctaAgent: 'ZeroAgent 0.8',
      ctaAgentUrl: '/en/zeroagent.html',
      ctaBench: 'vs VictoriaMetrics',
      ctaBenchUrl: '/en/benchmarks.html',
      ctaDeploy: 'Deploy & Operator',
      ctaDeployUrl: '/en/deploy.html',
      kpiAria: 'ZeroMetrics 0.8.0 and ZeroAgent 0.8.0 verified benchmark highlights',
      topicsAria: 'Explore ZeroMetrics 0.8.0 and ZeroAgent 0.8.0 capabilities',
      manualsTitle: 'Deploy & Operations',
      allDocsText: 'Browse all docs',
      allDocsUrl: '/en/guide.html',
      homeUrl: '/en/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      pdfText: 'PDF Benchmark Report',
      downloadText: 'Download v0.8.0',
      licenseText: 'Apache License 2.0 (Apache-2.0)',
    }
  : {
      pillText: 'v0.8.0 发布 · ZeroMetrics TSDB（15.5× 冷查）+ ZeroAgent 0.8 采集代理',
      pillUrl: '/benchmarks.html',
      subtitle: '高性能多租户时序数据库与边缘采集套件',
      leadBefore: '纯 Rust 打造，内置原生 Linux ',
      leadAfter: ' 与 61 个静态验证 Zerolang 内核。ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 一站式提供 0-ULP PromQL、内置 Web UI、Exemplars、基数防爆、多云无密 IAM、OIDC+RBAC 与 K8s Operator。',
      ctaPrimary: '快速开始',
      ctaPrimaryUrl: '/start.html',
      ctaAgent: 'ZeroAgent 0.8',
      ctaAgentUrl: '/zeroagent.html',
      ctaBench: '与 VM 实测对比',
      ctaBenchUrl: '/benchmarks.html',
      ctaDeploy: '部署与 Operator',
      ctaDeployUrl: '/deploy.html',
      kpiAria: 'ZeroMetrics 0.8.0 与 ZeroAgent 0.8.0 实测关键指标',
      topicsAria: '探索 ZeroMetrics 0.8.0 与 ZeroAgent 0.8.0 核心能力',
      manualsTitle: '部署与运维',
      allDocsText: '浏览全部文档',
      allDocsUrl: '/guide.html',
      homeUrl: '/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      pdfText: 'PDF 基准对比报告',
      downloadText: '下载 v0.8.0',
      licenseText: 'Apache License 2.0 (Apache-2.0)',
    }
)

const highlights = computed(() => isEn.value
  ? [
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '15.5× / 21.2×', label: '1.14M Cold / Warm vs VM', note: '428.0 ms Cold · 231.5 ms Warm · 53.6× Cached' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '-40.4% to -43.4%', label: 'High-Card Disk Savings', note: '500k: 2.106 B/s · 1.14M: 3.91 B/s vs VM' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '160 / 160', label: 'Prometheus 3.17 Parity', note: '0 real diffs (0-ULP) vs VM 54 real diffs' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '1,028.8 MiB', label: '1.14M Query Peak RSS', note: '-117.4 MiB vs v0.7 · -30.7% vs VM' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '11.52 MiB', label: 'Single Rust Binary', note: '-45% vs vmagent 20.93 MiB · pure zm-core' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '1.9×–4.5×', label: 'Lower Collector RSS', note: '19.8–53.0 vs vmagent 86.7–123.9 MiB' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '19.7×', label: 'Lower Pull Wire Traffic', note: 'RW v2 Zstd: 0.87 vs vmagent 17.27 B/s' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '0-Loss · 3.1×', label: 'Instant Outage Drain', note: '1.398M / 0 lost · <1ms net vs 2.13s net' },
    ]
  : [
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '15.5× / 21.2×', label: '1.14M 冷查 / 热查领先', note: '冷查 428.0 ms · 热查 231.5 ms · 缓存 53.6×' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '-40.4% ~ -43.4%', label: '高基数存储空间节省', note: '500k: 2.106 B/s · 1.14M: 3.91 B/s' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '160 / 160', label: 'Prometheus 3.17 语义一致', note: '0 实质偏差（0-ULP）vs VM 54 项偏差' },
      { kind: 'tsdb', tag: 'TSDB v0.8.0', value: '1,028.8 MiB', label: '1.14M 查询峰值 RSS', note: '较 v0.7 降 117.4 MiB · 较 VM 低 30.7%' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '11.52 MiB', label: '轻量独立二进制', note: '较 vmagent 20.93 MiB 小 45% · 仅依赖 zm-core' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '1.9×–4.5×', label: '采集器内存占用更低', note: '19.8–53.0 vs vmagent 86.7–123.9 MiB' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '19.7×', label: 'Pull 传输带宽节省', note: 'RW v2 Zstd: 0.87 vs vmagent 17.27 B/s' },
      { kind: 'agent', tag: 'ZeroAgent 0.8', value: '0 丢数 · 3.1×', label: '断网瞬间排空恢复', note: '139.8 万零丢失 · 净排空 <1ms vs 2.13s' },
    ]
)

const topics = computed(() => isEn.value
  ? [
      {
        title: 'ZeroAgent 0.8 Edge Collector', url: '/en/zeroagent.html',
        desc: '11.52 MiB Rust collector with 6 SDs, drop-in prometheus.yml, 6 push protocols, StreamAggr, ZMSPOOL1 io_uring spool, RW v2 Zstd, and live /relabel-debug UI.',
        icon: 'M4 12h16M12 4l8 8-8 8M4 6v12',
      },
      {
        title: '0-ULP PromQL, Web UI & Exemplars', url: '/en/promql.html',
        desc: '160/160 Prometheus 3.17.0 semantic parity, embedded zero-CDN Web UI (/ and /ui/), persistent Exemplars (ZMEX0001), and per-metric Cardinality Limiter.',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: 'Adaptive MIN2 Storage & v0.7+ Compat', url: '/en/docs/upgrade.html',
        desc: 'Core-aware io_uring waves, byte-budgeted 64-pt MIN2 pages, and permanent v0.7.0+ dual-read storage upgrade compatibility with zero-downtime compaction.',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: 'Multi-Cloud Ambient IAM & OIDC RBAC', url: '/en/docs/tenancy.html',
        desc: 'Zero-secret S3/GCS/Azure/OSS/COS tiering via ambient IAM, asymmetric OIDC/JWKS auth (RS/ES/EdDSA), and zero-bypass AST label-level RBAC.',
        icon: 'M12 3l8 4v5c0 5-3.5 8.5-8 10-4.5-1.5-8-5-8-10V7l8-4zm-3 9 2 2 4-4',
      },
      {
        title: 'Auto-Resharding, Operator & Hot Reload', url: '/en/deploy.html',
        desc: 'Pure-Go zm-operator (ZeroMetricsCluster + spec.agent) with drain-before-shrink RF3 online resharding and atomic SIGHUP / POST /-/reload config swaps.',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
      {
        title: 'Full Multi-Format Distribution', url: '/en/deploy.html',
        desc: 'One-line installer, hardened systemd .deb/.rpm packages (TSDB + standalone zeroagent), Docker Compose stacks, Helm v3 Charts, and Homebrew.',
        icon: 'M21 8l-9-5-9 5v8l9 5 9-5V8zm-9 4 9-5m-9 5v9m0-9L3 7',
      },
    ]
  : [
      {
        title: 'ZeroAgent 0.8 边缘采集代理', url: '/zeroagent.html',
        desc: '11.52 MiB 纯 Rust 代理：6 种服务发现、兼容 prometheus.yml、6 类推送协议、流式聚合、ZMSPOOL1 磁盘缓冲、RW v2 Zstd 与 /relabel-debug 调试器。',
        icon: 'M4 12h16M12 4l8 8-8 8M4 6v12',
      },
      {
        title: '0-ULP PromQL、内置 Web UI 与 Exemplars', url: '/promql.html',
        desc: '160/160 语义对齐 Prometheus 3.17.0；内置零 CDN Web 控制台（/ 与 /ui/）、原生持久化 Exemplars（ZMEX0001）及按指标隔离的基数限流器。',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: '自适应 MIN2 列存与 v0.7+ 永久兼容', url: '/docs/upgrade.html',
        desc: '核心感知 io_uring 预取波次与 64 点字节预算 MIN2 页；v0.7.0+ 永久双读兼容与后台压实无感升级，全程零停机、零数据丢失。',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: '多云无密 IAM 与 OIDC/JWKS 标签 RBAC', url: '/docs/tenancy.html',
        desc: 'S3/GCS/Azure/OSS/COS 支持无静态密钥 Ambient IAM；企业级 OIDC/JWKS（RS/ES/EdDSA）与 AST 层零绕过标签级 RBAC 权限隔离。',
        icon: 'M12 3l8 4v5c0 5-3.5 8.5-8 10-4.5-1.5-8-5-8-10V7l8-4zm-3 9 2 2 4-4',
      },
      {
        title: '在线弹性扩缩容、Operator 与热重载', url: '/deploy.html',
        desc: '纯 Go Kubernetes Operator（ZeroMetricsCluster + spec.agent）支持先疏散后缩容的 RF3 最小迁移重平衡，及 SIGHUP / POST /-/reload 零重启生效。',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
      {
        title: '开箱即用的多格式生产分发', url: '/deploy.html',
        desc: '一键脚本、加固 systemd 的 .deb/.rpm（含独立 zeroagent 包）、Docker Compose 完整栈、Helm v3 Chart 与 Homebrew 一应俱全。',
        icon: 'M21 8l-9-5-9 5v8l9 5 9-5V8zm-9 4 9-5m-9 5v9m0-9L3 7',
      },
    ]
)

const handbook = computed(() => isEn.value
  ? [
      { url: '/en/zeroagent.html', text: 'ZeroAgent 0.8 Product Overview & Quick Start' },
      { url: '/en/docs/zeroagent.html', text: 'ZeroAgent 0.8 Collector & Operations Guide' },
      { url: '/en/deploy.html', text: 'Deployment, Packaging, Helm & Kubernetes Operator' },
      { url: '/en/benchmarks.html', text: 'ZeroMetrics 0.8 + ZeroAgent 0.8 vs VictoriaMetrics + vmagent' },
      { url: '/en/docs/operations.html', text: 'Standalone Ops, Web UI, Exemplars, Cardinality & Hot Reload' },
      { url: '/en/docs/cluster.html', text: 'Shared Nothing Cluster, Online Auto-Resharding & Recovery' },
      { url: '/en/docs/tenancy.html', text: 'Multi-Cloud Ambient IAM, OIDC/JWKS & Label-Level RBAC' },
      { url: '/en/docs/upgrade.html', text: 'v0.7.0+ Storage Upgrade Compatibility & Rolling Upgrades' },
    ]
  : [
      { url: '/zeroagent.html', text: 'ZeroAgent 0.8 采集代理产品概览与快速体验' },
      { url: '/docs/zeroagent.html', text: 'ZeroAgent 0.8 使用与生产运维手册' },
      { url: '/deploy.html', text: '部署打包、Helm Chart 与 Kubernetes Operator' },
      { url: '/benchmarks.html', text: 'ZeroMetrics 0.8 + ZeroAgent 0.8 vs VictoriaMetrics + vmagent' },
      { url: '/docs/operations.html', text: '单机运维、内置 Web UI、Exemplars、基数限流与热重载' },
      { url: '/docs/cluster.html', text: 'Shared Nothing 集群、在线自动重分片与副本恢复' },
      { url: '/docs/tenancy.html', text: '多云无密 Ambient IAM、OIDC/JWKS 与标签级 RBAC' },
      { url: '/docs/upgrade.html', text: 'v0.7.0+ 存储升级兼容保证与集群滚动升级' },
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
            <a class="action secondary" :href="withBase(copy.ctaAgentUrl)">
              {{ copy.ctaAgent }}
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
        <div v-for="item in highlights" :key="item.label" class="kpi-item" :class="item.kind">
          <span class="kpi-tag">{{ item.tag }}</span>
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
      <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">{{ copy.licenseText }}</a>
      <a href="https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.0">{{ copy.downloadText }}</a>
      <a href="https://github.com/SamuelSupe/zerometrics">GitHub</a>
    </div>
  </footer>
</template>
