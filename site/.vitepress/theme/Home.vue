<script setup lang="ts">
import { withBase } from 'vitepress'
import SeriesPlot from './SeriesPlot.vue'
import QueryBench from './QueryBench.vue'
import './home.css'

const highlights = [
  { value: '13.00×', label: '1.14M 序列冷查提速', note: '508.9 ms vs VM 6,617.7 ms' },
  { value: '16.92×', label: '1.14M 无缓存热查', note: '289.5 ms vs VM 4,898.9 ms' },
  { value: '1.84×–2.27×', label: '裸机写入吞吐领先', note: '7.46M–11.72M samples/s' },
  { value: '-43.4%', label: '高基数存储空间节省', note: '500k: 2.106 vs 3.720 B/s' },
  { value: '160 / 160', label: 'Prometheus 3.17 语义一致', note: '0 实质偏差 vs VM 54 项偏差' },
  { value: 'io_uring', label: '原生 Linux 异步 I/O', note: '冷读系统调用减少 95.6%–97.6%' },
]

const topics = [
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
</script>

<template>
  <main class="landing">
    <section class="intro">
      <div class="wrap hero">
        <div class="hero-copy">
          <div class="release-pill">
            <a :href="withBase('/benchmarks.html')">v0.7.0 发布 · 原生 io_uring + 百万序列冷查 13.00×</a>
          </div>
          <h1>ZeroMetrics</h1>
          <h2>高性能多租户时序数据库</h2>
          <p>用 Rust 构建，内置原生 Linux <code>io_uring</code> 与 61 个静态验证 Zerolang 内核。支持 Prometheus 与 OpenTelemetry 写入，从单机到分布式集群共用一套 PromQL 接口。</p>
          <div class="hero-actions">
            <a class="action primary" :href="withBase('/start.html')">
              快速开始 <span class="vpi-arrow-right" aria-hidden="true" />
            </a>
            <a class="action secondary" :href="withBase('/benchmarks.html')">
              与 VictoriaMetrics 对比
            </a>
            <a class="action secondary" :href="withBase('/deploy.html')">
              运维打包部署
            </a>
          </div>
        </div>
        <div class="visual">
          <SeriesPlot />
        </div>
      </div>
    </section>
    <section class="kpi-strip" aria-label="v0.7.0 实测关键指标">
      <div class="wrap kpi-grid">
        <div v-for="item in highlights" :key="item.label" class="kpi-item">
          <strong>{{ item.value }}</strong>
          <span>{{ item.label }}</span>
          <small>{{ item.note }}</small>
        </div>
      </div>
    </section>
    <section class="topics" aria-label="了解 ZeroMetrics">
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
        <h2>部署与运维</h2>
        <a class="text-link" :href="withBase('/guide.html')">浏览全部文档 <span class="vpi-arrow-right" aria-hidden="true" /></a>
      </div>
      <div class="handbook">
        <a :href="withBase('/deploy.html')">运维打包与部署（脚本 / .deb / .rpm / Docker / Helm）</a>
        <a :href="withBase('/benchmarks.html')">ZeroMetrics 0.7.0 vs VictoriaMetrics 全量对比</a>
        <a :href="withBase('/docs/operations.html')">单机配置、io_uring 调优与监控</a>
        <a :href="withBase('/docs/cluster.html')">部署 Shared Nothing 集群与修复副本</a>
        <a :href="withBase('/docs/tenancy.html')">多租户配额与冷热对象存储分层</a>
        <a :href="withBase('/connect.html')">接入 Prometheus / OTLP 与 Grafana 看板</a>
        <a :href="withBase('/docs/queries.html')">排查慢查询与资源治理</a>
        <a :href="withBase('/docs/upgrade.html')">滚动升级、迁移与回退</a>
      </div>
    </section>
  </main>
  <footer class="home-footer">
    <div class="wrap">
      <a class="wordmark" :href="withBase('/')"><img :src="withBase('/logo.svg')" alt="" width="25" height="25" /> ZeroMetrics</a>
      <a :href="withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf')" target="_blank" rel="noopener">PDF 完整对比报告</a>
      <a href="https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0">下载 v0.7.0</a>
      <a href="https://github.com/SamuelSupe/zerometrics">GitHub</a>
    </div>
  </footer>
</template>
