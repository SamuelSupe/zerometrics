<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useData } from 'vitepress'

const { isDark, lang } = useData()
const isEn = computed(() => lang.value.startsWith('en'))
const surface = ref<HTMLCanvasElement>()
const minute = ref(37)
const width = 720
const height = 488
const depth = 0.5
const x = (time: number, row: number) => 25 + time * 488 + row * 178
const floor = (time: number, row: number) => 286 - time * 99 + row * 142

// An illustrative family of request rates. The cursor samples the central series.
function sample(t: number, d: number) {
  const peak = (center: number, spread: number) => Math.exp(-(((t - center) / spread) ** 2))
  const ridge = (center: number, spread: number) => Math.exp(-(((d - center) / spread) ** 2))
  return 13 + 7 * Math.sin(27 * t + d * 3) + 4 * Math.cos(12 * t - d * 9)
    + 112 * peak(.22 + .075 * Math.cos(d * 5), .087) * ridge(.33, .38)
    + 56 * peak(.4 + .08 * Math.sin(d * 6), .075) * ridge(.65, .44)
    + 222 * peak(.614 + .07 * Math.sin(d * 6.3), .094 + .012 * Math.sin(d * 8)) * ridge(.47, .335)
    + 92 * peak(.842 + .045 * Math.cos(d * 7), .065) * ridge(.67, .32)
    + 9 * Math.sin(36 * t - 10 * d) * Math.sin(Math.PI * t)
}

const cursor = computed(() => {
  const t = minute.value / 60
  const value = sample(t, depth)
  return {
    x: x(t, depth), y: floor(t, depth) - value, rate: Math.round(value * 4),
    time: minute.value === 60 ? '13:00' : '12:' + String(minute.value).padStart(2, '0'),
  }
})

function point(event: PointerEvent) {
  const rect = surface.value!.getBoundingClientRect()
  const local = (event.clientX - rect.left) / rect.width * width
  minute.value = Math.max(0, Math.min(60, Math.round((local - x(0, depth)) / 488 * 60)))
}

function draw() {
  const canvas = surface.value
  if (!canvas || !canvas.clientWidth) return
  const scale = canvas.clientWidth / width * Math.min(window.devicePixelRatio || 1, 3)
  canvas.width = Math.round(width * scale)
  canvas.height = Math.round(height * scale)
  const ctx = canvas.getContext('2d')!
  ctx.scale(scale, scale)
  const dark = isDark.value
  ctx.lineJoin = 'round'
  ctx.lineWidth = .85
  ctx.strokeStyle = dark ? '#344568' : '#d6e1f7'
  ctx.beginPath()
  for (let tick = 0; tick <= 24; tick++) {
    const t = tick / 24
    ctx.moveTo(x(t, 0), floor(t, 0))
    ctx.lineTo(x(t, 1), floor(t, 1))
  }
  for (let tick = 0; tick <= 12; tick++) {
    const d = tick / 12
    ctx.moveTo(x(0, d), floor(0, d))
    ctx.lineTo(x(1, d), floor(1, d))
  }
  ctx.stroke()

  // Paint from back to front so each trace occludes the grid behind it.
  const rows = 56
  const columns = 180
  for (let row = 0; row <= rows; row++) {
    const d = row / rows
    const hue = 191 + 46 * d
    const color = 'hsl(' + hue + ' 92% ' + (dark ? 68 : 52) + '%)'
    const curve = new Path2D()
    for (let i = 0; i <= columns; i++) {
      const t = i / columns
      curve.lineTo(x(t, d), floor(t, d) - sample(t, d))
    }
    const fill = new Path2D(curve)
    fill.lineTo(x(1, d), floor(1, d))
    fill.lineTo(x(0, d), floor(0, d))
    fill.closePath()
    const wash = ctx.createLinearGradient(0, 90, 0, 430)
    wash.addColorStop(0, dark ? '#256dfc40' : '#549aff4a')
    wash.addColorStop(1, dark ? '#10214a14' : '#f2f6ff15')
    ctx.fillStyle = wash
    ctx.fill(fill)
    ctx.strokeStyle = color
    ctx.globalAlpha = row === rows / 2 ? 1 : .74
    ctx.lineWidth = row === rows / 2 ? 2.5 : 1.2
    ctx.stroke(curve)
    ctx.globalAlpha = 1
  }
  ctx.fillStyle = dark ? '#a4b3ce' : '#657695'
  ctx.textAlign = 'center'
  const fontSize = Math.max(13, 10 * width / canvas.clientWidth)
  ctx.font = fontSize + 'px ui-monospace, monospace'
  for (let i = 0; i <= 4; i++) {
    ctx.fillText(i === 4 ? '13:00' : '12:' + String(i * 15).padStart(2, '0'),
      Math.min(x(i / 4, 1) + 3, width - fontSize * 1.6), floor(i / 4, 1) + fontSize + 12)
  }
}

let observer: ResizeObserver
onMounted(() => {
  observer = new ResizeObserver(draw)
  observer.observe(surface.value!)
})
onUnmounted(() => observer.disconnect())
watch(isDark, draw)
</script>

<template>
  <div class="plot" @pointermove="point" @pointerdown="point">
    <canvas ref="surface" aria-hidden="true" />
    <div class="pin" :style="{ left: cursor.x / width * 100 + '%', top: cursor.y / height * 100 + '%' }">
      <output aria-hidden="true"><span>{{ cursor.time }}</span><strong>{{ cursor.rate }} req/s</strong></output>
    </div>
    <input type="range" min="0" max="60" v-model.number="minute"
      :aria-label="isEn ? 'Sample request rate chart, press Left or Right arrow keys to inspect timestamps' : '请求速率示例，按左右键查看不同时间的样本'"
      :aria-valuetext="isEn ? `${cursor.time}, ${cursor.rate} requests per second` : `${cursor.time}，每秒 ${cursor.rate} 个请求`" />
    <div class="legend"><i />{{ isEn ? 'Sample request rate' : '请求速率示例' }}</div>
  </div>
</template>

<style scoped>
.plot { position: relative; width: 100%; aspect-ratio: 720/488; cursor: crosshair; touch-action: pan-y; }
canvas { position: absolute; inset: 0; width: 100%; height: 100%; }
input { position: absolute; width: 68%; height: 100%; inset: 0 auto 0 16%; opacity: 0; pointer-events: none; }
.plot:focus-within { outline: 2px solid var(--vp-c-brand-1); outline-offset: 3px; border-radius: 8px; }
.pin { position: absolute; pointer-events: none; width: 12px; height: 12px; transform: translate(-50%,-50%); border: 2px solid white; background: #1753ff; border-radius: 50%; box-shadow: 0 0 0 5px #3478ff33; }
.pin::before { position: absolute; content: ''; left: 50%; bottom: 125%; height: 42px; border-left: 1px dashed var(--vp-c-brand-1); }
output { display: flex; gap: 11px; align-items: center; font: 12px/1 var(--vp-font-family-mono); white-space: nowrap; background: var(--vp-c-bg); padding: 10px 12px; border-radius: 7px; border: 1px solid var(--vp-c-divider); box-shadow: 0 4px 14px #1a437b0d; position: absolute; bottom: calc(100% + 42px); left: 50%; transform: translateX(-50%); }
output span { color: var(--vp-c-text-2); }
output strong { font-weight: 600; color: var(--vp-c-brand-1); }
.legend { display: flex; align-items: center; gap: 8px; color: var(--vp-c-text-2); position: absolute; left: 4%; bottom: 6%; font-size: 12px; }
.legend i { width: 16px; height: 2px; background: #3974ff; }
@media (max-width: 560px) {
  .legend { bottom: 2%; font-size: 10px; left: 0; gap: 4px; }
  .legend i { width: 10px; }
  output { padding: 7px 8px; font-size: 10px; gap: 6px; bottom: calc(100% + 22px); }
  .pin::before { height: 21px; }
  .pin { width: 9px; height: 9px; }
}
</style>
