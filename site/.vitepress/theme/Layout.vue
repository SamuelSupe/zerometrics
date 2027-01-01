<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import DefaultTheme from 'vitepress/theme'

type Section = { text: string, items: { link: string }[] }
const { page, theme } = useData<{ sidebar: Section[] }>()
const section = computed(() => {
  const url = '/' + page.value.relativePath.replace(/\.md$/, '')
  return theme.value.sidebar.find(group => group.items.some(item => item.link === url))?.text
})
</script>

<template>
  <DefaultTheme.Layout>
    <template #doc-before>
      <nav v-if="section" class="doc-trail" aria-label="当前位置">
        <a :href="withBase('/guide.html')">文档中心</a>
        <span aria-hidden="true" class="vpi-chevron-right" /> {{ section }}
      </nav>
      <div v-if="section === '历史版本'" class="archive-notice">
        本页保留旧版设计与测试条件。使用 0.7.0 时请查阅<a :href="withBase('/docs/cluster-design.html')">集群架构</a>、<a :href="withBase('/docs/cluster.html')">运维手册</a>和<a :href="withBase('/docs/testing.html')">验证说明</a>。
      </div>
    </template>
  </DefaultTheme.Layout>
</template>
