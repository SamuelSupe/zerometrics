import { defineConfig } from 'vitepress';

export default defineConfig({
  base: '/zerometrics/',
  lang: 'zh-CN',
  title: 'ZeroMetrics',
  description: '纯 Rust + Zerolang 高性能多租户时序数据库与 100% 标准 PromQL 引擎',
  cleanUrls: false,
  lastUpdated: false,

  markdown: {
    languageAlias: {
      promql: 'log',
    },
  },

  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/zerometrics/logo.svg' }],
    ['meta', { name: 'theme-color', content: '#1d4ed8' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:title', content: 'ZeroMetrics 0.6.0 文档' }],
    [
      'meta',
      {
        property: 'og:description',
        content: '纯 Rust + 61×2 双架构静态验证 Zerolang SIMD 内核，100% 兼容 Prometheus 3.17.0 标准 PromQL 的多租户时序数据库',
      },
    ],
  ],

  themeConfig: {
    logo: '/logo.svg',
    siteTitle: 'ZeroMetrics',

    nav: [
      { text: '快速开始', link: '/docs/operations' },
      { text: 'PromQL 兼容', link: '/promql' },
      { text: '性能报告', link: '/benchmarks' },
      {
        text: '架构与运维',
        items: [
          { text: '存储与 Zerolang 内核', link: '/docs/architecture' },
          { text: '0.6.0 集群架构', link: '/docs/cluster-design' },
          { text: '集群运维手册', link: '/docs/cluster' },
          { text: '故障隔离与在线变更', link: '/docs/cluster-publication' },
          { text: '租户与冷热分层运维', link: '/docs/tenancy' },
          { text: '构建与全量验证', link: '/docs/testing' },
        ],
      },
      {
        text: 'Releases v0.6.0',
        link: 'https://github.com/SamuelSupe/zerometrics/releases',
      },
    ],

    sidebar: [
      {
        text: '快速入门',
        collapsed: false,
        items: [
          { text: '首页概览', link: '/' },
          { text: '单机运维手册', link: '/docs/operations' },
        ],
      },
      {
        text: '核心架构与 Zerolang',
        collapsed: false,
        items: [
          { text: '数据路径与 Zerolang 内核', link: '/docs/architecture' },
          { text: '0.6.0 集群架构', link: '/docs/cluster-design' },
          { text: '多租户与冷热分层设计', link: '/docs/multi-tenant-object-storage' },
        ],
      },
      {
        text: 'PromQL 与查询',
        collapsed: false,
        items: [
          { text: 'Prometheus 3.17.0 100% 兼容', link: '/promql' },
          { text: '查询分析、取消与资源治理', link: '/docs/queries' },
        ],
      },
      {
        text: '单机与多租户运维',
        collapsed: false,
        items: [
          { text: '租户与冷热分层运维', link: '/docs/tenancy' },
          { text: '数据导入、导出与恢复', link: '/docs/migration' },
        ],
      },
      {
        text: '分布式集群与升级',
        collapsed: false,
        items: [
          { text: '0.6.0 集群运维', link: '/docs/cluster' },
          { text: '故障隔离与在线变更', link: '/docs/cluster-publication' },
          { text: '集群滚动升级与回退', link: '/docs/upgrade' },
        ],
      },
      {
        text: '验证与性能基准',
        collapsed: false,
        items: [
          { text: '0.6.0 性能基准与 PDF 报告', link: '/benchmarks' },
          { text: '构建与全量验证', link: '/docs/testing' },
          { text: '0.5.0 功能验证', link: '/docs/validation-0.5' },
          { text: '0.4.0 Shared Nothing 验证', link: '/docs/validation-0.4' },
          { text: '0.4.0 集群混测与 VM 对照', link: '/docs/cluster-performance-0.4' },
          { text: '0.1.1 单机查询验收', link: '/docs/query-performance' },
        ],
      },
      {
        text: '历史版本归档',
        collapsed: true,
        items: [
          { text: '0.3.0 Zerolang 内核增强', link: '/docs/zerolang-kernels-0.3' },
          { text: '0.3.0 x86_64 与 ARM64 内核', link: '/docs/zerolang-x86_64-0.3' },
          { text: '0.3.0 检查点与主副本切换', link: '/docs/checkpoint-leader-0.3' },
          { text: '0.3.0 集群运维手册', link: '/docs/cluster-0.3' },
          { text: '0.3.0 集群混合读写', link: '/docs/cluster-performance-0.3' },
          { text: '0.3.0 集群同步落盘复测', link: '/docs/cluster-stability-0.3' },
          { text: '0.3.0 构建、回归与压测', link: '/docs/testing-0.3' },
          { text: '0.3.0 功能验收', link: '/docs/validation-0.3' },
          { text: '0.2.1 集群扩缩容与混测', link: '/docs/cluster-scaling' },
          { text: '0.2.1 原生集群设计', link: '/docs/cluster-design-0.2' },
          { text: '0.2.0 集群验证记录', link: '/docs/cluster-validation' },
          { text: '0.1.0 单机验收记录', link: '/docs/validation' },
        ],
      },
    ],

    search: {
      provider: 'local',
      options: {
        translations: {
          button: {
            buttonText: '搜索文档',
            buttonAriaLabel: '搜索文档',
          },
          modal: {
            displayDetails: '显示详细列表',
            resetButtonTitle: '清除查询条件',
            backButtonTitle: '关闭搜索',
            noResultsText: '未找到相关文档',
            footer: {
              selectText: '选择',
              selectKeyAriaLabel: '回车确认',
              navigateText: '切换',
              navigateUpKeyAriaLabel: '向上移动',
              navigateDownKeyAriaLabel: '向下移动',
              closeText: '关闭',
              closeKeyAriaLabel: 'Esc 键关闭',
            },
          },
        },
      },
    },

    editLink: {
      pattern: ({ filePath }) =>
        filePath.startsWith('docs/')
          ? `https://github.com/SamuelSupe/zerometrics/edit/main/${filePath}`
          : `https://github.com/SamuelSupe/zerometrics/edit/main/site/${filePath}`,
      text: '在 GitHub 上编辑此页',
    },

    outline: {
      level: [2, 3],
      label: '本页目录',
    },

    docFooter: {
      prev: '上一页',
      next: '下一页',
    },

    returnToTopLabel: '回到顶部',
    sidebarMenuLabel: '菜单',
    darkModeSwitchLabel: '主题',
    lightModeSwitchTitle: '切换到浅色模式',
    darkModeSwitchTitle: '切换到深色模式',

    socialLinks: [
      { icon: 'github', link: 'https://github.com/SamuelSupe/zerometrics' },
    ],

    footer: {
      message: 'ZeroMetrics 0.6.0 · 纯 Rust + 61×2 静态验证 Zerolang SIMD 内核',
      copyright: '100% Prometheus 3.17.0 标准 PromQL 兼容 · Shared Nothing 多租户时序数据库',
    },
  },
});
