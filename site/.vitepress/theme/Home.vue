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
      pillText: 'v0.8.2 Released · 73×2 Zerolang SIMD (MIN2 5.15× · Kahan Hist 2.71× · ZeroAgent Parsers 1.99×)',
      pillUrl: '/benchmarks.html#v082-simd',
      subtitle: 'High-Performance Multi-Tenant TSDB & Edge Collector Suite',
      leadBefore: 'Pure Rust with native Linux ',
      leadAfter: ' and 73×2 (146) statically verified Zerolang SIMD kernels accelerating both ZeroMetrics 0.8.2 and ZeroAgent 0.8.2. Ship 0-ULP PromQL, 0-OOM high-cardinality streaming, 37.9M s/s RW v2 forwarding, built-in Web UI, Exemplars, Ambient IAM, OIDC/JWKS RBAC, and K8s Operator.',
      ctaPrimary: 'Quick Start',
      ctaPrimaryUrl: '/start.html',
      ctaAgent: 'ZeroAgent 0.8.2',
      ctaAgentUrl: '/zeroagent.html',
      ctaBench: 'vs VictoriaMetrics',
      ctaBenchUrl: '/benchmarks.html',
      ctaDeploy: 'Deploy & Operator',
      ctaDeployUrl: '/deploy.html',
      kpiAria: 'ZeroMetrics 0.8.2 and ZeroAgent 0.8.2 verified benchmark highlights',
      topicsAria: 'Explore ZeroMetrics 0.8.2 and ZeroAgent 0.8.2 capabilities',
      manualsTitle: 'Deploy & Operations',
      allDocsText: 'Browse all docs',
      allDocsUrl: '/guide.html',
      homeUrl: '/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf',
      pdfText: 'PDF Benchmark Report',
      downloadText: 'Download v0.8.2',
      licenseText: 'Apache License 2.0 (Apache-2.0)',
    }
  : {
      pillText: 'v0.8.2 发布 · 73×2 Zerolang SIMD（MIN2 5.15× · 原生直方图 2.71× · ZeroAgent 解析 1.99×）',
      pillUrl: '/zh/benchmarks.html#v082-simd',
      subtitle: '高性能多租户时序数据库与边缘采集套件',
      leadBefore: '纯 Rust 打造，内置原生 Linux ',
      leadAfter: ' 与 73×2（146 个）静态验证 Zerolang SIMD 内核，同步加速 ZeroMetrics 0.8.2 与 ZeroAgent 0.8.2。一站式提供 0-ULP PromQL、高基数 0 OOM 流式聚合、37.9M/s RW v2 转发、内置 Web UI、Exemplars、多云无密 IAM、OIDC+RBAC 与 K8s Operator。',
      ctaPrimary: '快速开始',
      ctaPrimaryUrl: '/zh/start.html',
      ctaAgent: 'ZeroAgent 0.8.2',
      ctaAgentUrl: '/zh/zeroagent.html',
      ctaBench: '与 VM 实测对比',
      ctaBenchUrl: '/zh/benchmarks.html',
      ctaDeploy: '部署与 Operator',
      ctaDeployUrl: '/zh/deploy.html',
      kpiAria: 'ZeroMetrics 0.8.2 与 ZeroAgent 0.8.2 实测关键指标',
      topicsAria: '探索 ZeroMetrics 0.8.2 与 ZeroAgent 0.8.2 核心能力',
      manualsTitle: '部署与运维',
      allDocsText: '浏览全部文档',
      allDocsUrl: '/zh/guide.html',
      homeUrl: '/zh/',
      pdfUrl: '/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf',
      pdfText: 'PDF 基准对比报告',
      downloadText: '下载 v0.8.2',
      licenseText: 'Apache License 2.0 (Apache-2.0)',
    }
)

const highlights = computed(() => isEn.value
  ? [
      { kind: 'tsdb', tag: 'TSDB v0.8.2 SIMD', value: '5.15× / 2.71×', label: '73×2 Zerolang MIN2 & Hist SIMD', note: 'MIN2 541.6M/s · Welford 1.78× · SCALED_DOD 1.60×' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '15.5× / 21.2×', label: '1.14M Cold / Warm vs VM', note: '428.0 ms Cold · 231.5 ms Warm · 53.6× Cached' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '+26.2× / -80.3%', label: 'Late Writes & W3 300k Peak RSS', note: 'W6 late 3.41M/s · stats=all +46.7× · 0 false OOM' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '160 / 160', label: 'Prometheus 3.17 Parity', note: '0 real diffs (0-ULP) vs VM 54 · -40–43% disk' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2 SIMD', value: '1.99× / 1.30×', label: 'Zerolang SIMD Text Parsers', note: 'Graphite 783+ MiB/s · Influx 472 MiB/s · PromText 1.20×' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '34.6M / 37.9M', label: 'RW v1 / RW v2 Zstd Push s/s', note: '3.80×–5.01× vs v0.8.0 · 1.64× less CPU than vmagent' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '2.5×–3.4×', label: 'Lower Pull CPU vs vmagent', note: '400k@2s: 0.78s vs 2.63s · 11.2×–19.7× less wire' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '-24.3× · 0 Storm', label: '100-Tenant RSS & 20k Reload', note: 'RSS 1,500 → 61.8 MiB · 0 STALE_NAN · 11.52 MiB bin' },
    ]
  : [
      { kind: 'tsdb', tag: 'TSDB v0.8.2 SIMD', value: '5.15× / 2.71×', label: '73×2 Zerolang MIN2 与直方图加速', note: 'MIN2 541.6M/s · Welford 1.78× · SCALED_DOD 1.60×' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '15.5× / 21.2×', label: '1.14M 冷查 / 热查领先', note: '冷查 428.0 ms · 热查 231.5 ms · 缓存 53.6×' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '+26.2× / -80.3%', label: '乱序迟到写与 W3 峰值内存', note: 'W6 迟到写 3.41M/s · stats=all +46.7× · 0 误 OOM' },
      { kind: 'tsdb', tag: 'TSDB v0.8.2', value: '160 / 160', label: 'Prometheus 3.17 语义一致', note: '0 偏差（0-ULP）vs VM 54 · 高基数省盘 40–43%' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2 SIMD', value: '1.99× / 1.30×', label: 'Zerolang SIMD 文本解析加速', note: 'Graphite 783+ MiB/s · Influx 472 MiB/s · PromText 1.20×' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '34.6M / 37.9M', label: 'RW v1 / RW v2 Zstd 推送吞吐', note: '较 v0.8.0 快 3.80×–5.01× · CPU 较 vmagent 低 1.64×' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '2.5×–3.4×', label: 'Pull 抓取 CPU 全面反超 vmagent', note: '400k@2s：0.78s vs 2.63s · 省带宽 11.2×–19.7×' },
      { kind: 'agent', tag: 'ZeroAgent 0.8.2', value: '-24.3× · 0 风暴', label: '100 租户内存与 20k 热重载', note: 'RSS 1,500→61.8 MiB · 0 STALE_NAN · 11.52 MiB 体积' },
    ]
)

const topics = computed(() => isEn.value
  ? [
      {
        title: 'ZeroAgent 0.8.2 Edge Collector', url: '/zeroagent.html',
        desc: '11.52 MiB Rust collector now accelerated by Zerolang SIMD parsers (Graphite 1.99×, Influx 1.30×, PromText 1.20×), FlatBatch arena, 34.6M–37.9M s/s RW push, 2.5×–3.4× lower Pull CPU than vmagent, and 0-storm 20k reload.',
        icon: 'M4 12h16M12 4l8 8-8 8M4 6v12',
      },
      {
        title: '0-ULP PromQL, SIMD SoA & Exemplars', url: '/promql.html',
        desc: '160/160 Prometheus 3.17.0 parity; v0.8.2 adds zero-copy Welford 1.78×, 5.4 G/s extrema, and 2.71× Kahan native histograms on top of 0-OOM streaming, +46.7× stats=all, built-in Web UI, and persistent Exemplars.',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: '73×2 Zerolang MIN2 Storage & v0.7+ Compat', url: '/docs/upgrade.html',
        desc: 'v0.8.2 SIMD MIN2 byte-plane finish 5.15× (541.6M/s), decode 2.15× (760.9M/s), SCALED_DOD 1.60×, deadlock-free singleflight (-80.3% RSS), +26.2× late writes, and permanent v0.7.0+ dual-read compatibility.',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: 'Multi-Cloud Ambient IAM & OIDC RBAC', url: '/docs/tenancy.html',
        desc: 'Zero-secret S3/GCS/Azure/OSS/COS tiering via ambient IAM, asymmetric OIDC/JWKS auth (RS/ES/EdDSA), and zero-bypass AST label-level RBAC.',
        icon: 'M12 3l8 4v5c0 5-3.5 8.5-8 10-4.5-1.5-8-5-8-10V7l8-4zm-3 9 2 2 4-4',
      },
      {
        title: 'Auto-Resharding, Operator & Hot Reload', url: '/deploy.html',
        desc: 'Pure-Go zm-operator (ZeroMetricsCluster + spec.agent) with drain-before-shrink RF3 online resharding and atomic SIGHUP / POST /-/reload config swaps.',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
      {
        title: 'Full Multi-Format Distribution', url: '/deploy.html',
        desc: 'One-line installer, hardened systemd .deb/.rpm packages (TSDB + standalone zeroagent), Docker Compose stacks, Helm v3 Charts, and Homebrew.',
        icon: 'M21 8l-9-5-9 5v8l9 5 9-5V8zm-9 4 9-5m-9 5v9m0-9L3 7',
      },
    ]
  : [
      {
        title: 'ZeroAgent 0.8.2 边缘采集代理', url: '/zh/zeroagent.html',
        desc: '11.52 MiB 纯 Rust 代理：v0.8.2 新增 Zerolang SIMD 解析加速（Graphite 1.99×、Influx 1.30×、PromText 1.20×），叠加 FlatBatch、34.6M–37.9M/s RW 转发、低 2.5×–3.4× Pull CPU 与 20k 零风暴热重载。',
        icon: 'M4 12h16M12 4l8 8-8 8M4 6v12',
      },
      {
        title: '0-ULP PromQL、SIMD SoA 与 Exemplars', url: '/zh/promql.html',
        desc: '160/160 对齐 Prometheus 3.17.0；v0.8.2 新增零拷贝 Welford 1.78×、5.4 G/s 极值与 2.71× Kahan 原生直方图，叠加 0 OOM 流式查询、+46.7× stats=all、内置 Web UI 与持久化 Exemplars。',
        icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
      },
      {
        title: '73×2 Zerolang MIN2 列存与 v0.7+ 兼容', url: '/zh/docs/upgrade.html',
        desc: 'v0.8.2 SIMD MIN2 编码快 5.15×（541.6M/s）、解码快 2.15×（760.9M/s）、SCALED_DOD 1.60×，叠加无死锁 singleflight（-80.3% RSS）、+26.2× 迟到写与 v0.7.0+ 永久双读兼容。',
        icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
      },
      {
        title: '多云无密 IAM 与 OIDC/JWKS 标签 RBAC', url: '/zh/docs/tenancy.html',
        desc: 'S3/GCS/Azure/OSS/COS 支持无静态密钥 Ambient IAM；企业级 OIDC/JWKS（RS/ES/EdDSA）与 AST 层零绕过标签级 RBAC 权限隔离。',
        icon: 'M12 3l8 4v5c0 5-3.5 8.5-8 10-4.5-1.5-8-5-8-10V7l8-4zm-3 9 2 2 4-4',
      },
      {
        title: '在线弹性扩缩容、Operator 与热重载', url: '/zh/deploy.html',
        desc: '纯 Go Kubernetes Operator（ZeroMetricsCluster + spec.agent）支持先疏散后缩容的 RF3 最小迁移重平衡，及 SIGHUP / POST /-/reload 零重启生效。',
        icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
      },
      {
        title: '开箱即用的多格式生产分发', url: '/zh/deploy.html',
        desc: '一键脚本、加固 systemd 的 .deb/.rpm（含独立 zeroagent 包）、Docker Compose 完整栈、Helm v3 Chart 与 Homebrew 一应俱全。',
        icon: 'M21 8l-9-5-9 5v8l9 5 9-5V8zm-9 4 9-5m-9 5v9m0-9L3 7',
      },
    ]
)

const handbook = computed(() => isEn.value
  ? [
      { url: '/zeroagent.html', text: 'ZeroAgent 0.8.2 Product Overview & Quick Start' },
      { url: '/docs/zeroagent.html', text: 'ZeroAgent 0.8.2 Collector & Operations Guide' },
      { url: '/deploy.html', text: 'Deployment, Packaging, Helm & Kubernetes Operator' },
      { url: '/benchmarks.html', text: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics + vmagent' },
      { url: '/docs/operations.html', text: 'Standalone Ops, Web UI, Exemplars, Cardinality & Hot Reload' },
      { url: '/docs/cluster.html', text: 'Shared Nothing Cluster, Online Auto-Resharding & Recovery' },
      { url: '/docs/tenancy.html', text: 'Multi-Cloud Ambient IAM, OIDC/JWKS & Label-Level RBAC' },
      { url: '/docs/upgrade.html', text: 'v0.7.0+ Storage Upgrade Compatibility & Rolling Upgrades' },
    ]
  : [
      { url: '/zh/zeroagent.html', text: 'ZeroAgent 0.8.2 采集代理产品概览与快速体验' },
      { url: '/zh/docs/zeroagent.html', text: 'ZeroAgent 0.8.2 使用与生产运维手册' },
      { url: '/zh/deploy.html', text: '部署打包、Helm Chart 与 Kubernetes Operator' },
      { url: '/zh/benchmarks.html', text: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics + vmagent' },
      { url: '/zh/docs/operations.html', text: '单机运维、内置 Web UI、Exemplars、基数限流与热重载' },
      { url: '/zh/docs/cluster.html', text: 'Shared Nothing 集群、在线自动重分片与副本恢复' },
      { url: '/zh/docs/tenancy.html', text: '多云无密 Ambient IAM、OIDC/JWKS 与标签级 RBAC' },
      { url: '/zh/docs/upgrade.html', text: 'v0.7.0+ 存储升级兼容保证与集群滚动升级' },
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
      <a href="https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.2">{{ copy.downloadText }}</a>
      <a href="https://github.com/SamuelSupe/zerometrics">GitHub</a>
    </div>
  </footer>
</template>
