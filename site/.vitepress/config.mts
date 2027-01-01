import { defineConfig } from 'vitepress'

const repo = 'https://github.com/SamuelSupe/zerometrics'
const description = '用 Rust 构建的多租户时序数据库。接入 Prometheus 和 OpenTelemetry，用 PromQL 查询单机和集群中的指标。'

export default defineConfig({
  base: '/zerometrics/',
  lang: 'zh-CN',
  title: 'ZeroMetrics',
  description,
  markdown: { languageAlias: { promql: 'log' } },
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/zerometrics/logo.svg' }],
    ['meta', { name: 'theme-color', content: '#2356eb' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:description', content: description }],
  ],
  themeConfig: {
    logo: '/logo.svg',
    nav: [
      { text: '文档中心', link: '/guide', activeMatch: '^/(guide|start|connect|docs/)' },
      { text: '打包与部署', link: '/deploy' },
      { text: 'PromQL', link: '/promql' },
      { text: '与 VM 对比', link: '/benchmarks' },
      { text: 'v0.7.0', link: repo + '/releases/tag/v0.7.0' },
    ],
    sidebar: [
      {
        text: '开始使用', collapsed: false,
        items: [
          { text: '文档导览', link: '/guide' },
          { text: '快速开始', link: '/start' },
          { text: '接入指标与看板', link: '/connect' },
        ],
      },
      {
        text: '查询指标', collapsed: false,
        items: [
          { text: 'PromQL 查询与兼容性', link: '/promql' },
          { text: '慢查询与资源治理', link: '/docs/queries' },
        ],
      },
      {
        text: '部署与运维', collapsed: false,
        items: [
          { text: '部署与打包方案', link: '/deploy' },
          { text: '单机配置与运维', link: '/docs/operations' },
          { text: '集群部署与恢复', link: '/docs/cluster' },
          { text: '租户与冷热分层', link: '/docs/tenancy' },
          { text: '隔离故障与在线扩缩容', link: '/docs/cluster-publication' },
          { text: '导入与导出数据', link: '/docs/migration' },
          { text: '滚动升级与回退', link: '/docs/upgrade' },
        ],
      },
      {
        text: '理解架构', collapsed: false,
        items: [
          { text: '数据路径与存储内核', link: '/docs/architecture' },
          { text: '集群路由与一致性', link: '/docs/cluster-design' },
        ],
      },
      {
        text: '性能与验证', collapsed: false,
        items: [
          { text: 'ZeroMetrics vs VictoriaMetrics', link: '/benchmarks' },
          { text: 'v0.7.0 架构演进与工程验证', link: '/docs/vs-victoriametrics' },
          { text: '构建与验证', link: '/docs/testing' },
        ],
      },
      {
        text: '历史版本', collapsed: true,
        items: [
          { text: '0.5 · 功能验证', link: '/docs/validation-0.5' },
          { text: '0.4 · Shared Nothing 验证', link: '/docs/validation-0.4' },
          { text: '0.4 · 集群混测与对照', link: '/docs/cluster-performance-0.4' },
          { text: '0.3 · 多租户与对象存储设计', link: '/docs/multi-tenant-object-storage' },
          { text: '0.3 · Zerolang 内核增强', link: '/docs/zerolang-kernels-0.3' },
          { text: '0.3 · x86_64 与 ARM64 内核', link: '/docs/zerolang-x86_64-0.3' },
          { text: '0.3 · 检查点与主副本切换', link: '/docs/checkpoint-leader-0.3' },
          { text: '0.3 · 集群运维', link: '/docs/cluster-0.3' },
          { text: '0.3 · 集群混合读写', link: '/docs/cluster-performance-0.3' },
          { text: '0.3 · 集群同步落盘', link: '/docs/cluster-stability-0.3' },
          { text: '0.3 · 构建与回归', link: '/docs/testing-0.3' },
          { text: '0.3 · 功能验收', link: '/docs/validation-0.3' },
          { text: '0.2 · 集群扩缩容', link: '/docs/cluster-scaling' },
          { text: '0.2 · 原生集群设计', link: '/docs/cluster-design-0.2' },
          { text: '0.2 · 集群验证', link: '/docs/cluster-validation' },
          { text: '0.1 · 单机查询验收', link: '/docs/query-performance' },
          { text: '0.1 · 单机验收', link: '/docs/validation' },
        ],
      },
    ],
    search: {
      provider: 'local',
      options: {
        miniSearch: {
          options: {
            // Use overlapping pairs so a Chinese phrase is searchable inside a longer heading.
            tokenize: (input: string) => {
              const words = input.match(/\p{Script=Han}+|[\p{Script=Latin}\p{N}_]+/gu) ?? []
              return words.flatMap(word => /\p{Script=Han}/u.test(word) && word.length > 1
                ? Array.from({ length: word.length - 1 }, (_, i) => word.slice(i, i + 2))
                : [word])
            },
          },
          searchOptions: { combineWith: 'AND', fuzzy: false },
        },
        translations: {
          button: { buttonText: '搜索文档', buttonAriaLabel: '搜索文档' },
          modal: {
            displayDetails: '显示详细列表',
            resetButtonTitle: '清除查询条件',
            backButtonTitle: '关闭搜索',
            noResultsText: '未找到相关文档',
            footer: {
              selectText: '选择', selectKeyAriaLabel: '回车确认',
              navigateText: '切换', navigateUpKeyAriaLabel: '向上移动',
              navigateDownKeyAriaLabel: '向下移动', closeText: '关闭', closeKeyAriaLabel: 'Esc 键关闭',
            },
          },
        },
      },
    },
    editLink: {
      pattern: ({ filePath }) => 'https://github.com/SamuelSupe/zerometrics/edit/main/' +
        (filePath.startsWith('docs/') ? filePath : 'site/' + filePath),
      text: '在 GitHub 上编辑此页',
    },
    outline: { level: [2, 3], label: '本页目录' },
    docFooter: { prev: '上一篇', next: '下一篇' },
    returnToTopLabel: '回到顶部',
    sidebarMenuLabel: '文档目录',
    darkModeSwitchLabel: '外观',
    lightModeSwitchTitle: '切换到浅色模式',
    darkModeSwitchTitle: '切换到深色模式',
    socialLinks: [{ icon: 'github', link: repo, ariaLabel: 'ZeroMetrics GitHub 仓库' }],
    notFound: {
      title: '找不到这个页面',
      quote: '链接可能已变更，可以从文档中心重新查找。',
      linkLabel: '返回首页', linkText: '返回首页',
    },
  },
})
