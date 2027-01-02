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
    </template>
    <template #doc-after>
      <div class="doc-license">
        <template v-if="isEn">
          ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 · Released under the
          <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a>.
        </template>
        <template v-else>
          ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 · 基于
          <a href="https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE" target="_blank" rel="noopener">Apache License 2.0 (Apache-2.0)</a>
          开源协议发布。
        </template>
      </div>
    </template>
  </DefaultTheme.Layout>
</template>
