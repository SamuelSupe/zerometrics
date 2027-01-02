import { defineConfig } from 'vitepress'

const repo = 'https://github.com/SamuelSupe/zerometrics'
const enDescription = 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2: high-performance multi-tenant Rust TSDB and lightweight metric collector with native io_uring, 73×2 verified Zerolang SIMD kernels, 0-ULP PromQL, built-in Web UI, Exemplars, multi-cloud Ambient IAM, OIDC/JWKS RBAC, and Kubernetes Operator.'
const zhDescription = 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2：用 Rust 构建的高性能多租户时序数据库与轻量级指标采集代理。原生 io_uring、73×2 静态验证 Zerolang SIMD 内核、0-ULP PromQL、内置 Web UI、Exemplars、多云无密 IAM、OIDC+RBAC 与 K8s Operator。'

function editLinkPattern({ filePath }: { filePath: string }) {
  const base = 'https://github.com/SamuelSupe/zerometrics/edit/main/'
  if (filePath.startsWith('zh/docs/')) {
    return base + 'docs/' + filePath.slice('zh/docs/'.length)
  }
  if (filePath.startsWith('docs/')) {
    return base + 'docs/en/' + filePath.slice('docs/'.length)
  }
  return base + 'site/' + filePath
}

export default defineConfig({
  base: '/zerometrics/',
  title: 'ZeroMetrics',
  markdown: { languageAlias: { promql: 'log' } },
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/zerometrics/logo.svg' }],
    ['meta', { name: 'theme-color', content: '#2356eb' }],
    ['meta', { property: 'og:type', content: 'website' }],
  ],
  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'ZeroMetrics',
      description: enDescription,
      head: [
        ['meta', { property: 'og:description', content: enDescription }],
      ],
      themeConfig: {
        nav: [
          { text: 'Docs', link: '/guide', activeMatch: '^/(guide|start|connect|docs/(?!zeroagent))' },
          { text: 'ZeroAgent 0.8.2', link: '/zeroagent', activeMatch: '^/(zeroagent|docs/zeroagent)' },
          { text: 'Deploy', link: '/deploy' },
          { text: 'PromQL', link: '/promql' },
          { text: 'vs VM', link: '/benchmarks' },
          { text: 'v0.8.2', link: repo + '/releases/tag/v0.8.2' },
        ],
        sidebar: [
          {
            text: 'Get Started', collapsed: false,
            items: [
              { text: 'Documentation Guide', link: '/guide' },
              { text: 'Quick Start', link: '/start' },
              { text: 'Connect & Grafana', link: '/connect' },
            ],
          },
          {
            text: 'ZeroAgent 0.8.2 Collector', collapsed: false,
            items: [
              { text: 'ZeroAgent 0.8.2 Overview', link: '/zeroagent' },
              { text: 'ZeroAgent 0.8.2 Operations Guide', link: '/docs/zeroagent' },
            ],
          },
          {
            text: 'Querying', collapsed: false,
            items: [
              { text: 'PromQL, Exemplars & Parity', link: '/promql' },
              { text: 'Slow Queries & Resource Governance', link: '/docs/queries' },
            ],
          },
          {
            text: 'Deploy & Operations', collapsed: false,
            items: [
              { text: 'Deploy, Packaging & K8s Operator', link: '/deploy' },
              { text: 'Standalone Ops, Web UI & Reload', link: '/docs/operations' },
              { text: 'Cluster Ops, Resharding & Recovery', link: '/docs/cluster' },
              { text: 'Ambient IAM, OIDC RBAC & Tiering', link: '/docs/tenancy' },
              { text: 'Fault Isolation & Online Scaling', link: '/docs/cluster-publication' },
              { text: 'Import & Export Data', link: '/docs/migration' },
              { text: 'v0.7.0+ Upgrade Compat & Rollback', link: '/docs/upgrade' },
            ],
          },
          {
            text: 'Architecture', collapsed: false,
            items: [
              { text: 'Data Path & Storage Engine', link: '/docs/architecture' },
              { text: 'Cluster Routing & Consistency', link: '/docs/cluster-design' },
            ],
          },
          {
            text: 'Benchmarks & Verification', collapsed: false,
            items: [
              { text: 'ZeroMetrics & ZeroAgent vs VM', link: '/benchmarks' },
              { text: 'v0.8.2 Architecture & Verification', link: '/docs/vs-victoriametrics' },
              { text: 'Build & Verification', link: '/docs/testing' },
            ],
          },
        ],
        editLink: {
          pattern: editLinkPattern,
          text: 'Edit this page on GitHub',
        },
        footer: {
          message: 'Released under the <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a>.',
          copyright: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2',
        },
        outline: { level: [2, 3], label: 'On this page' },
        docFooter: { prev: 'Previous page', next: 'Next page' },
        lastUpdated: { text: 'Last updated' },
        returnToTopLabel: 'Return to top',
        sidebarMenuLabel: 'Menu',
        darkModeSwitchLabel: 'Appearance',
        lightModeSwitchTitle: 'Switch to light theme',
        darkModeSwitchTitle: 'Switch to dark theme',
        langMenuLabel: 'Change language',
        notFound: {
          title: 'Page not found',
          quote: 'This link may have moved. Try finding the page from the Documentation Guide.',
          linkLabel: 'Back to home',
          linkText: 'Back to home',
        },
      },
    },
    zh: {
      label: '简体中文',
      lang: 'zh-CN',
      link: '/zh/',
      title: 'ZeroMetrics',
      description: zhDescription,
      head: [
        ['meta', { property: 'og:description', content: zhDescription }],
      ],
      themeConfig: {
        nav: [
          { text: '文档中心', link: '/zh/guide', activeMatch: '^/zh/(guide|start|connect|docs/(?!zeroagent))' },
          { text: 'ZeroAgent 0.8.2', link: '/zh/zeroagent', activeMatch: '^/zh/(zeroagent|docs/zeroagent)' },
          { text: '打包与部署', link: '/zh/deploy' },
          { text: 'PromQL', link: '/zh/promql' },
          { text: '与 VM 对比', link: '/zh/benchmarks' },
          { text: 'v0.8.2', link: repo + '/releases/tag/v0.8.2' },
        ],
        sidebar: [
          {
            text: '开始使用', collapsed: false,
            items: [
              { text: '文档导览', link: '/zh/guide' },
              { text: '快速开始', link: '/zh/start' },
              { text: '接入指标与看板', link: '/zh/connect' },
            ],
          },
          {
            text: 'ZeroAgent 0.8.2 采集代理', collapsed: false,
            items: [
              { text: 'ZeroAgent 0.8.2 产品概览', link: '/zh/zeroagent' },
              { text: 'ZeroAgent 0.8.2 使用与运维手册', link: '/zh/docs/zeroagent' },
            ],
          },
          {
            text: '查询指标', collapsed: false,
            items: [
              { text: 'PromQL、Exemplars 与兼容性', link: '/zh/promql' },
              { text: '慢查询与资源治理', link: '/zh/docs/queries' },
            ],
          },
          {
            text: '部署与运维', collapsed: false,
            items: [
              { text: '部署、打包与 K8s Operator', link: '/zh/deploy' },
              { text: '单机配置、Web UI 与热重载', link: '/zh/docs/operations' },
              { text: '集群部署、弹性扩缩容与恢复', link: '/zh/docs/cluster' },
              { text: '多云无密 IAM、OIDC RBAC 与分层', link: '/zh/docs/tenancy' },
              { text: '隔离故障与在线变更', link: '/zh/docs/cluster-publication' },
              { text: '导入与导出数据', link: '/zh/docs/migration' },
              { text: 'v0.7.0+ 存储兼容与滚动升级', link: '/zh/docs/upgrade' },
            ],
          },
          {
            text: '理解架构', collapsed: false,
            items: [
              { text: '数据路径与存储内核', link: '/zh/docs/architecture' },
              { text: '集群路由与一致性', link: '/zh/docs/cluster-design' },
            ],
          },
          {
            text: '性能与验证', collapsed: false,
            items: [
              { text: 'ZeroMetrics & ZeroAgent vs VM', link: '/zh/benchmarks' },
              { text: 'v0.8.2 架构演进与工程验证', link: '/zh/docs/vs-victoriametrics' },
              { text: '构建与验证', link: '/zh/docs/testing' },
            ],
          },
        ],
        editLink: {
          pattern: editLinkPattern,
          text: '在 GitHub 上编辑此页',
        },
        footer: {
          message: '基于 <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a> 开源协议发布。',
          copyright: 'ZeroMetrics 0.8.2 + ZeroAgent 0.8.2',
        },
        outline: { level: [2, 3], label: '本页目录' },
        docFooter: { prev: '上一篇', next: '下一篇' },
        lastUpdated: { text: '最后更新于' },
        returnToTopLabel: '回到顶部',
        sidebarMenuLabel: '文档目录',
        darkModeSwitchLabel: '外观',
        lightModeSwitchTitle: '切换到浅色模式',
        darkModeSwitchTitle: '切换到深色模式',
        langMenuLabel: '切换语言',
        notFound: {
          title: '找不到这个页面',
          quote: '链接可能已变更，可以从文档中心重新查找。',
          linkLabel: '返回首页',
          linkText: '返回首页',
        },
      },
    },
  },
  themeConfig: {
    logo: '/logo.svg',
    search: {
      provider: 'local',
      options: {
        miniSearch: {
          options: {
            // Use overlapping bigrams for CJK phrases while keeping full Latin/numeric words for English.
            tokenize: (input: string) => {
              const words = input.match(/\p{Script=Han}+|[\p{Script=Latin}\p{N}_]+/gu) ?? []
              return words.flatMap(word => /\p{Script=Han}/u.test(word) && word.length > 1
                ? Array.from({ length: word.length - 1 }, (_, i) => word.slice(i, i + 2))
                : [word])
            },
          },
          searchOptions: { combineWith: 'AND', fuzzy: false },
        },
        locales: {
          root: {
            translations: {
              button: { buttonText: 'Search docs', buttonAriaLabel: 'Search docs' },
              modal: {
                displayDetails: 'Display detailed list',
                resetButtonTitle: 'Reset search',
                backButtonTitle: 'Close search',
                noResultsText: 'No results found',
                footer: {
                  selectText: 'to select', selectKeyAriaLabel: 'Enter to select',
                  navigateText: 'to navigate', navigateUpKeyAriaLabel: 'Arrow up',
                  navigateDownKeyAriaLabel: 'Arrow down', closeText: 'to close', closeKeyAriaLabel: 'Escape to close',
                },
              },
            },
          },
          zh: {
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
      },
    },
    socialLinks: [{ icon: 'github', link: repo, ariaLabel: 'ZeroMetrics GitHub' }],
  },
})
