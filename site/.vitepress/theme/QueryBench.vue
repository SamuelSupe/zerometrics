<script setup lang="ts">
import { shallowRef } from 'vue'
import { withBase } from 'vitepress'

// 90-second runs from the query comparison report, table 1.
const workloads = [
  { name: '混合查询', note: '轮询 1,200 个区间和即时查询用例。', qps: [4012.44, 283.44], p99: [4.63, 62.86] },
  { name: '高基数聚合', note: '将 5 万条序列聚合为 4 或 10 个结果。', qps: [379.10, 9.22], p99: [68.51, 1005.89] },
  { name: '并发读写', note: '按每秒 100 万点写入新数据，同时查询历史窗口。', qps: [3778.84, 271.12], p99: [4.80, 71.62] },
]
const selected = shallowRef(workloads[0])
const engines = ['ZeroMetrics 0.6.0', 'VictoriaMetrics v1.159.0']
const metrics = [
  { key: 'qps', name: '查询吞吐', unit: 'QPS', direction: '越高越好' },
  { key: 'p99', name: 'P99 延迟', unit: 'ms', direction: '越低越好' },
] as const
const number = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
</script>

<template>
  <section class="results">
    <div class="wrap">
      <div class="section-title">
        <h2>单机查询性能</h2>
        <a class="text-link" :href="withBase('/benchmarks.html#queries')">查看完整报告 <span class="vpi-arrow-right" aria-hidden="true" /></a>
      </div>
      <p>1,005 万条时序，2.35 亿个样本。两款数据库在同一台 ARM64 主机上分别测试，均限制为 8 vCPU、16 GiB 内存。</p>
      <div class="controls">
        <div class="workloads" role="group" aria-label="查询场景">
          <button v-for="item in workloads" :key="item.name" :aria-pressed="selected === item" @click="selected = item">{{ item.name }}</button>
        </div>
        <span>8 并发 · 关闭结果缓存 · 每轮 90 秒</span>
      </div>
      <div aria-live="polite" aria-atomic="true">
        <div class="graphs">
          <figure v-for="metric in metrics" :key="metric.key">
            <figcaption>{{ metric.name }} <small>{{ metric.direction }}</small></figcaption>
            <div v-for="(engine, i) in engines" :key="engine" class="measurement">
              <div class="reading">
                <span>{{ engine }}</span>
                <strong>{{ number.format(selected[metric.key][i]) }} <small>{{ metric.unit }}</small></strong>
              </div>
              <div class="track"><div :style="{width: selected[metric.key][i] / Math.max(...selected[metric.key]) * 100 + '%'}" /></div>
            </div>
          </figure>
        </div>
        <p class="detail">{{ selected.note }}<template v-if="selected === workloads[2]">ZeroMetrics 使用异步 WAL，VictoriaMetrics 的内存数据刷盘间隔为 1 秒。</template></p>
      </div>
    </div>
  </section>
</template>
