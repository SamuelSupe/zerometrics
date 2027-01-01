<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import DefaultTheme from 'vitepress/theme'

type Section = { text: string, items: { link: string }[] }
const { page, theme, lang } = useData<{ sidebar: Section[] }>()
const isEn = computed(() => lang.value.startsWith('en'))
const section = computed(() => {
  const url = '/' + page.value.relativePath.replace(/\.md$/, '')
  const sidebar = Array.isArray(theme.value.sidebar) ? theme.value.sidebar : []
  return sidebar.find(group => group.items.some(item => item.link === url))?.text
})
</script>

<template>
  <DefaultTheme.Layout>
    <template #doc-before>
      <nav v-if="section" class="doc-trail" :aria-label="isEn ? 'Breadcrumb' : '当前位置'">
        <a :href="withBase(isEn ? '/en/guide.html' : '/guide.html')">{{ isEn ? 'Docs' : '文档中心' }}</a>
        <span aria-hidden="true" class="vpi-chevron-right" /> {{ section }}
      </nav>
      <div v-if="section === '历史版本' || section === 'Historical Versions'" class="archive-notice">
        <template v-if="isEn">
          This page preserves historical design and test conditions. For v0.7.0, see
          <a :href="withBase('/en/docs/cluster-design.html')">Cluster Architecture</a>,
          <a :href="withBase('/en/docs/cluster.html')">Cluster Operations</a>, and
          <a :href="withBase('/en/docs/testing.html')">Build &amp; Verification</a>.
        </template>
        <template v-else>
          本页保留旧版设计与测试条件。使用 0.7.0 时请查阅<a :href="withBase('/docs/cluster-design.html')">集群架构</a>、<a :href="withBase('/docs/cluster.html')">运维手册</a>和<a :href="withBase('/docs/testing.html')">验证说明</a>。
        </template>
      </div>
    </template>
  </DefaultTheme.Layout>
</template>
