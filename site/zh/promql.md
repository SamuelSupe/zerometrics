---
description: ZeroMetrics 0.8.2 统一 SoA 向量化 PromQL 引擎与 73×2 Zerolang SIMD（Welford 1.78×、极值 5.4 G/s、Kahan 原生直方图 2.71×）、0 误 OOM 高基数流式聚合、stats=all 列存快路径、原生持久化 Exemplars、TSDB 基数诊断、AST 零绕过标签级 RBAC 与 Prometheus 3.17.0 0-ULP 兼容性验证。
---

# PromQL、Exemplars 与兼容性

先用 `vector(1)` 检查租户凭据和查询入口，再用 `up` 验证写入样本。**ZeroMetrics 0.8.2** 在进程内使用统一的纯 Rust SoA 向量化引擎（`crates/zm-promql` + `SeriesBatch`，零 Go / 零 CGO）并由 **73×2 = 146** 个静态验证 Zerolang SIMD 叶函数加速，叠加自适应 64 点字节预算 `MIN2` 列存、核心感知 `io_uring` 预取、无死锁 `Blocks` singleflight 与流式波次内存退还机制，百万序列冷查较 VictoriaMetrics 快达 **15.46×**、无缓存热查快达 **21.16×**，同时以 **Prometheus 3.17.0** 为 0-ULP 语义基线。

## 执行即时与范围查询

按[快速开始](./start.md)启动单机后（集群模式将 `base` 指向 `zm-select` 的 `http://127.0.0.1:8429`），也可以直接在浏览器打开内置 Web UI（`http://127.0.0.1:8428/`）交互执行表达式：

```bash
base=http://127.0.0.1:8428
auth=run/local/auth/101.read.headers

# 即时查询
curl -fsSG -H @"$auth" "$base/api/v1/query" \
  --data-urlencode 'query=vector(1)'

# 范围查询（最近 15 分钟，步长 30s）
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_range" \
  --data-urlencode 'query=up{job="zerometrics"}' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end" \
  --data-urlencode 'step=30s'
```

- `start` 和 `end` 支持 Unix 秒或 RFC 3339 时间，正数 `step` 决定相邻求值时刻的间隔。
- `rate(http_requests_total[5m])` 中的 `[5m]` 决定每次求值回看窗口；即时向量选择器默认回看 5 分钟，子查询省略步长默认 60 秒。
- 若查询触发租户配额或内存/样本硬预算，参见[慢查询与资源治理](./docs/queries.md)。

## v0.8.2 查询引擎与企业能力亮点

- **v0.8.2 Zerolang SoA 稠密与原生直方图 SIMD（0-ULP 比特级一致）**：全栈扩展至 **73×2 = 146** 个双架构静态验证 Zerolang 叶函数（`12×2` 护栏页 C 套件）：零拷贝 `dense_welford_finite` 提速 **`1.78×`**（`1,650 → 925 µs`，端到端 `stddev` 较 v0.8.1 快 **`1.26×`**），`accumulate_extrema`（`min`/`max`）提速 **`1.24×–1.48×`**（`5.4 G/s`），`dense_binop` 保持 **`1.00×–1.07×`** 零回退（`DENSE_BINOP_FFI_MIN = 4_096`），原生直方图 `hist_combine_kahan` 使 Kahan 补偿 `HistAccumulator::add` 提速 **`2.08×–2.71×`**（`sum`，`2.21 G bkt/s`）与 **`1.41×–1.42×`**（`avg`），非补偿 `add`/`sub` 保持 **`1.00×`** 内联持平。
- **100k–500k 高基数流式查询 0 误 OOM & 峰值 RSS 锐降**：延续自 v0.8.1，在 `eval_fused_morsel_agg` 与 `eval_fused_morsel_topk` 中执行波次瞬态内存配额 RAII 退还与 Wave-1 自适应分波，彻底消除 `W1`（33.3h 2,000 万点）与 `W4`（10k 原生直方图 60 步）在默认 `256 MiB` 限额下的 HTTP 422 误报 OOM；配合无死锁 `Blocks` singleflight（`16× → 1×` 冷页去重）与多核 `decode_pool()`，将 `W3` 30 万序列查询峰值 RSS 压降 **`-80.3%`**（`1,113.37 → 219.03 MiB`）。
- **`stats=all`、`limit=100` 与重型算子多核加速**：恢复 `stats=all` 列存与融合波次快路径，使 `W3` 排障查询提速最高 **`+46.7×`**（`406.9 → 8.7 ms`）；`/api/v1/label/*/values?limit=100` 流式提前截断提速 **`+17.0×`**（`6.11 → 0.36 ms`）；并行化 `topk`、`group_left`、`label_replace` 与大结果集 JSON 排序；新增独立 `meta_queries` 信号量泳道，混合负载下元数据 QPS 提升 **`3.81×`**、`label_pod_values` P50 快 **`10.5×`**。
- **自适应 `MIN2` 与核心感知波次**：延续 `ninedb-bench` 三档全胜表现，`medium` 冷查 **`280.6 ms`**（P99 **`26.2 ms`**），`highcard-1.14m` 冷查 **`428.0 ms`**（**15.46×** vs VM）、无缓存热查 **`231.5 ms`**（**21.16×** vs VM）、`Q86` **`42.1 ms`**、无缓存热查峰值 RSS **`1,028.8 MiB`**（较 VM 低 30.7%）。
- **原生持久化 Exemplars（`ZMEX0001`）**：支持在 Remote Write v1/v2 与 OTLP 中采集 Exemplars（受 `exemplars.mode: store|drop|reject` 控制，自动将 OTLP 二进制 `trace_id`/`span_id` 转为十六进制），通过原子快照 `exemplars.bin` 持久化；v0.8.1 为 `ExemplarStore` 引入轻量倒排索引与锁外规范化，高并发 `/api/v1/query_exemplars` P50 提速 **`2.68×`**。
- **AST 层零绕过标签级 RBAC**：启用 `auth.mode: oidc` + `rbac_roles` 后，角色的 `label_selectors` 在 PromQL AST 解析阶段强制注入（位于 `RangeCache` 查表与写入之前，杜绝跨角色缓存串读），同步覆盖 `/query`、`/query_range`、`/series`、`/labels`、`/label/<name>/values`、`/query_exemplars` 与 `/read`。
- **实时 TSDB 与基数诊断**：`/api/v1/status/tsdb` 返回 Prometheus 规范的 `headStats`、指标/标签基数 Top 榜单；`/api/v1/status/cardinality` 返回生效的按指标/按标签限流规则与分项拒绝计数。

### 查询 Exemplars 示例

```bash
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_exemplars" \
  --data-urlencode 'query=rate(http_request_duration_seconds_bucket[5m])' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end"
```

## 选择原始数据或汇总数据

**原始指标名始终读取原始样本。** 拉长 Grafana 时间范围或增大步长都不会静默切换数据层。原始样本过期后，使用 `<原名>:zm:<层名>:<统计量>` 显式查询已保留的汇总。

例如，[tiers.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/tiers.yaml) 为租户 101 保留 72 小时原始样本，另用 `five` 层保存 30 天的 5 分钟汇总：

| 要查的数据 | PromQL |
| --- | --- |
| 最近 1 小时原始 CPU 使用率的最大值 | `max_over_time(cpu_usage[1h])` |
| 最近 7 天各个已结束窗口中最高的 CPU 使用率 | `max_over_time(cpu_usage:zm:five:max[7d])` |
| 按服务汇总最近一个 5 分钟窗口的请求增量 | `sum by (service) (requests_total:zm:five:increase)` |
| 从最近一个窗口的原生直方图估算 P95 | `histogram_quantile(0.95, latency_seconds:zm:five:histogram)` |

汇总窗口按 UTC 对齐，结果时间戳取窗口右端点。详见[单机配置与运维](./docs/operations.md)。

## 查询与诊断 HTTP 接口

下表路径均以 `/api/v1` 开头，表达式可通过 GET 查询参数或 POST 表单字段传入：

| 任务 | 方法与路径 | 用法与权限 |
| --- | --- | --- |
| PromQL 求值 | GET / POST `/query`、`/query_range` | `read`；支持 OIDC/JWKS 标签级 RBAC 自动注入 |
| **Exemplars 检索** | GET / POST `/query_exemplars` | `read`；按表达式与 `[start, end]` 返回关联 `trace_id`/`span_id` |
| 调试表达式 | GET / POST `/format_query`、`/parse_query` | `read`；返回标准格式化文本或抽象语法树 |
| 发现序列与标签 | GET / POST `/series`、`/labels`、`/label/<name>/values` | `read`；支持 Prometheus 3.x `U__` UTF-8 转义 |
| 指标元信息 | GET `/metadata` | `read`；查看指标类型、帮助文本与单位 |
| **TSDB 与基数诊断** | GET `/status/tsdb`、`/status/cardinality` | `operate`；查看头块统计、高基数 Top 榜单与限流拒绝明细 |
| Remote Read | POST `/read` | `read`；支持 Snappy `SAMPLES` 与 CRC32C 校验 `STREAMED_XOR_CHUNKS` |

## 兼容范围

引擎支持 UTF-8 引号语法（如 `{"metric.name", "utf8.label"="val"}`）、`@`、负 `offset`、子查询与原生直方图运算，解析最大嵌套深度 128：

- **计数器起始时间**：请求头附加 `X-Prometheus-Use-Start-Timestamps: true` 即可在 `rate`/`increase` 等运算中使用 Remote Write v2 写入的 `start_timestamp`。
- **范围修饰符**：`smoothed`（`O(steps + samples)` 双指针滑动）可用于 `delta`、`increase`、`rate`，`anchored` 还可用于 `changes`、`resets`。两者不可同时使用，也不适用于直方图样本。
- **实验语法**：拒绝 `limitk`、`limit_ratio` 等实验聚合器、`info()`/`mad_over_time()`/`sort_by_label()` 等[实验函数](https://github.com/SamuelSupe/zerometrics/blob/main/crates/zm-promql/src/parser.rs)以及二元 `fill(...)` 修饰符（普通指标名 `fill` 仍可正常查询）。
- **告警/记录规则**：ZeroMetrics 专注高性能存储与查询，不在 TSDB 进程内执行告警/记录规则评估；`/api/v1/rules` 对合法请求返回空成功响应供客户端探测。

## 复验兼容性与 0-ULP 正确性

ZeroMetrics 0.8.2 在单机、集群与裸机 `ninedb-bench` 上持续通过严格的 Prometheus 3.17.0 实时比对（详细数据见[性能对比 · Oracle 章节](./benchmarks.md#oracle)与[构建与验证](./docs/testing.md)）：

| 检查套件 | 实测结果 | 核对内容 |
| --- | --- | --- |
| `ninedb-bench` 实时 Oracle 对照 | **156/160 精确 · 160/160 语义一致（0 实质偏差）** | `medium`（68/68）+ `highcard-500k`（88/92 精确 + 4 非确定性并列/`limit` 序）；同期 VictoriaMetrics v1.159.0 存在 54 项实质偏差 |
| [官方语料回放](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compare.py) | **2,977 / 2,977** | 2,559 项结果一致，418 项返回等价错误 |
| [上游合规测试](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compliance.sh) | **660 / 660，零跳过** | 先核对抓取输入，再逐点比较查询结果 |
| [实时差分](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/differential.py) | **681 / 681，零失败** | 对照 Prometheus 3.17.0 的解析、深层表达式、浮点求值、直方图与起始时间 |
| Rust 单元、属性与黄金升级测试 | **全量通过（含 `MINI`/`MIN2` 黄金兼容与 RBAC 零绕过）** | 覆盖全部核心不变量、Exemplars 持久化、OIDC/JWKS 与 AST 标签过滤 |

按[构建与验证](./docs/testing.md)准备本地 OrbStack Linux 环境后，在仓库根目录执行：

```bash
make cluster-setup
make unit
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```
