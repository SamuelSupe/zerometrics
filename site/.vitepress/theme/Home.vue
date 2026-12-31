<script setup lang="ts">
import { withBase } from 'vitepress'
import SeriesPlot from './SeriesPlot.vue'
import QueryBench from './QueryBench.vue'
import './home.css'

const topics = [
  {
    title: '原生 PromQL', url: '/promql.html',
    desc: '用熟悉的表达式查询指标，沿用已有的 Grafana 看板。查询语义对齐 Prometheus 3.17.0。',
    icon: 'M3 17V6m0 11q0 4 4 4h14M6 13h3l3-9 4 13 2-7h4',
  },
  {
    title: '多租户与冷热分层', url: '/docs/tenancy.html',
    desc: '为各租户分配写入配额，设置保留期和降采样规则，将冷数据归档到 S3 或 MinIO。',
    icon: 'm12 2 10 5-10 5L2 7zM2 12l10 5 10-5M2 17l10 5 10-5',
  },
  {
    title: '分布式集群', url: '/docs/cluster-design.html',
    desc: '独立部署写入、查询和存储节点。按业务选择副本确认方式，在线调整集群规模。',
    icon: 'M9 3h6v5H9zM2 16h6v5H2zm14 0h6v5h-6zM12 8v4M5 16v-4h14v4',
  },
]
</script>

<template>
  <main class="landing">
    <section class="intro">
      <div class="wrap hero">
        <div class="hero-copy">
          <h1>ZeroMetrics</h1>
          <h2>高性能多租户时序数据库</h2>
          <p>用 Rust 构建，支持 Prometheus 和 OpenTelemetry 写入。从单机到分布式集群，使用同一套 PromQL 查询接口。</p>
          <div class="hero-actions">
            <a class="action primary" :href="withBase('/start.html')">
              快速开始 <span class="vpi-arrow-right" aria-hidden="true" />
            </a>
            <a class="action secondary" :href="withBase('/guide.html')">
              <svg viewBox="0 0 24 24" aria-hidden="true">
                <path d="M12 6c-2-1.7-6-2.2-10-1.5v14c4-.7 8-.2 10 1.5 2-1.7 6-2.2 10-1.5v-14C18 3.8 14 4.3 12 6Zm0 0v14"/>
              </svg> 阅读文档
            </a>
          </div>
        </div>
        <div class="visual">
          <SeriesPlot />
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
        <a :href="withBase('/docs/operations.html')">配置单机实例</a>
        <a :href="withBase('/docs/cluster.html')">部署集群与修复副本</a>
        <a :href="withBase('/connect.html')">接入指标与看板</a>
        <a :href="withBase('/docs/queries.html')">排查慢查询</a>
        <a :href="withBase('/docs/migration.html')">导入与导出数据</a>
        <a :href="withBase('/docs/upgrade.html')">滚动升级与回退</a>
      </div>
    </section>
  </main>
  <footer class="home-footer">
    <div class="wrap">
      <a class="wordmark" :href="withBase('/')"><img :src="withBase('/logo.svg')" alt="" width="25" height="25" /> ZeroMetrics</a>
      <a href="https://github.com/SamuelSupe/zerometrics/releases/tag/v0.6.0">下载 v0.6.0</a>
      <a href="https://github.com/SamuelSupe/zerometrics">GitHub</a>
    </div>
  </footer>
</template>
