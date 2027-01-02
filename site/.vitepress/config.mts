import { defineConfig } from 'vitepress'

const repo = 'https://github.com/SamuelSupe/zerometrics'
const zhDescription = 'ZeroMetrics 0.8.1 + ZeroAgent 0.8.1：用 Rust 构建的高性能多租户时序数据库与轻量级指标采集代理。原生 io_uring、0-ULP PromQL、内置 Web UI、Exemplars、多云无密 IAM、OIDC+RBAC 与 K8s Operator。'
const enDescription = 'ZeroMetrics 0.8.1 + ZeroAgent 0.8.1: high-performance multi-tenant Rust TSDB and lightweight metric collector with native io_uring, 0-ULP PromQL, built-in Web UI, Exemplars, multi-cloud Ambient IAM, OIDC/JWKS RBAC, and Kubernetes Operator.'

function editLinkPattern({ filePath }: { filePath: string }) {
  const base = 'https://github.com/SamuelSupe/zerometrics/edit/main/'
  if (filePath.startsWith('en/docs/')) {
    return base + 'docs/en/' + filePath.slice('en/docs/'.length)
  }
  if (filePath.startsWith('docs/')) {
    return base + filePath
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
      label: '简体中文',
      lang: 'zh-CN',
      title: 'ZeroMetrics',
      description: zhDescription,
      head: [
        ['meta', { property: 'og:description', content: zhDescription }],
      ],
      themeConfig: {
        nav: [
          { text: '文档中心', link: '/guide', activeMatch: '^/(guide|start|connect|docs/(?!zeroagent))' },
          { text: 'ZeroAgent 0.8.1', link: '/zeroagent', activeMatch: '^/(zeroagent|docs/zeroagent)' },
          { text: '打包与部署', link: '/deploy' },
          { text: 'PromQL', link: '/promql' },
          { text: '与 VM 对比', link: '/benchmarks' },
          { text: 'v0.8.1', link: repo + '/releases/tag/v0.8.1' },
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
            text: 'ZeroAgent 0.8.1 采集代理', collapsed: false,
            items: [
              { text: 'ZeroAgent 0.8.1 产品概览', link: '/zeroagent' },
              { text: 'ZeroAgent 0.8.1 使用与运维手册', link: '/docs/zeroagent' },
            ],
          },
          {
            text: '查询指标', collapsed: false,
            items: [
              { text: 'PromQL、Exemplars 与兼容性', link: '/promql' },
              { text: '慢查询与资源治理', link: '/docs/queries' },
            ],
          },
          {
            text: '部署与运维', collapsed: false,
            items: [
              { text: '部署、打包与 K8s Operator', link: '/deploy' },
              { text: '单机配置、Web UI 与热重载', link: '/docs/operations' },
              { text: '集群部署、弹性扩缩容与恢复', link: '/docs/cluster' },
              { text: '多云无密 IAM、OIDC RBAC 与分层', link: '/docs/tenancy' },
              { text: '隔离故障与在线变更', link: '/docs/cluster-publication' },
              { text: '导入与导出数据', link: '/docs/migration' },
              { text: 'v0.7.0+ 存储兼容与滚动升级', link: '/docs/upgrade' },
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
              { text: 'ZeroMetrics & ZeroAgent vs VM', link: '/benchmarks' },
              { text: 'v0.8.1 架构演进与工程验证', link: '/docs/vs-victoriametrics' },
              { text: '构建与验证', link: '/docs/testing' },
            ],
          },
        ],
        editLink: {
          pattern: editLinkPattern,
          text: '在 GitHub 上编辑此页',
        },
        footer: {
          message: '基于 <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a> 开源协议发布。',
          copyright: 'ZeroMetrics 0.8.1 + ZeroAgent 0.8.1',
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
    en: {
      label: 'English',
      lang: 'en-US',
      link: '/en/',
      title: 'ZeroMetrics',
      description: enDescription,
      head: [
        ['meta', { property: 'og:description', content: enDescription }],
      ],
      themeConfig: {
        nav: [
          { text: 'Docs', link: '/en/guide', activeMatch: '^/en/(guide|start|connect|docs/(?!zeroagent))' },
          { text: 'ZeroAgent 0.8.1', link: '/en/zeroagent', activeMatch: '^/en/(zeroagent|docs/zeroagent)' },
          { text: 'Deploy', link: '/en/deploy' },
          { text: 'PromQL', link: '/en/promql' },
          { text: 'vs VM', link: '/en/benchmarks' },
          { text: 'v0.8.1', link: repo + '/releases/tag/v0.8.1' },
        ],
        sidebar: [
          {
            text: 'Get Started', collapsed: false,
            items: [
              { text: 'Documentation Guide', link: '/en/guide' },
              { text: 'Quick Start', link: '/en/start' },
              { text: 'Connect & Grafana', link: '/en/connect' },
            ],
          },
          {
            text: 'ZeroAgent 0.8.1 Collector', collapsed: false,
            items: [
              { text: 'ZeroAgent 0.8.1 Overview', link: '/en/zeroagent' },
              { text: 'ZeroAgent 0.8.1 Operations Guide', link: '/en/docs/zeroagent' },
            ],
          },
          {
            text: 'Querying', collapsed: false,
            items: [
              { text: 'PromQL, Exemplars & Parity', link: '/en/promql' },
              { text: 'Slow Queries & Resource Governance', link: '/en/docs/queries' },
            ],
          },
          {
            text: 'Deploy & Operations', collapsed: false,
            items: [
              { text: 'Deploy, Packaging & K8s Operator', link: '/en/deploy' },
              { text: 'Standalone Ops, Web UI & Reload', link: '/en/docs/operations' },
              { text: 'Cluster Ops, Resharding & Recovery', link: '/en/docs/cluster' },
              { text: 'Ambient IAM, OIDC RBAC & Tiering', link: '/en/docs/tenancy' },
              { text: 'Fault Isolation & Online Scaling', link: '/en/docs/cluster-publication' },
              { text: 'Import & Export Data', link: '/en/docs/migration' },
              { text: 'v0.7.0+ Upgrade Compat & Rollback', link: '/en/docs/upgrade' },
            ],
          },
          {
            text: 'Architecture', collapsed: false,
            items: [
              { text: 'Data Path & Storage Engine', link: '/en/docs/architecture' },
              { text: 'Cluster Routing & Consistency', link: '/en/docs/cluster-design' },
            ],
          },
          {
            text: 'Benchmarks & Verification', collapsed: false,
            items: [
              { text: 'ZeroMetrics & ZeroAgent vs VM', link: '/en/benchmarks' },
              { text: 'v0.8.1 Architecture & Verification', link: '/en/docs/vs-victoriametrics' },
              { text: 'Build & Verification', link: '/en/docs/testing' },
            ],
          },
        ],
        editLink: {
          pattern: editLinkPattern,
          text: 'Edit this page on GitHub',
        },
        footer: {
          message: 'Released under the <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a>.',
          copyright: 'ZeroMetrics 0.8.1 + ZeroAgent 0.8.1',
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
          en: {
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
        },
      },
    },
    socialLinks: [{ icon: 'github', link: repo, ariaLabel: 'ZeroMetrics GitHub' }],
  },
})
