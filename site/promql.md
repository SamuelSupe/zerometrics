---
description: ZeroMetrics 0.7.0 统一 SoA 向量化 PromQL 引擎用法、HTTP 查询接口、降采样层查询与 Prometheus 3.17.0 0-ULP 兼容性验证。
---

# PromQL 查询与兼容性

先用 `vector(1)` 检查租户凭据和查询入口，再用 `up` 检查 Prometheus 写入的数据。**ZeroMetrics 0.7.0** 在进程内使用统一的纯 Rust SoA 向量化引擎（`crates/zm-promql` + `SeriesBatch`，已彻底退役旧标量回退路径，零 Go / 零 CGO）解析和执行 PromQL，查询语义以 **Prometheus 3.17.0** 的默认功能为 0-ULP 基线。

## 执行即时查询

按[快速开始](./start.md)启动单机后，在项目根目录或发行包目录执行。下文的命令共用 `base` 和 `auth` 两个变量。

```bash
base=http://127.0.0.1:8428
auth=run/local/auth/101.read.headers
curl -fsSG -H @"$auth" "$base/api/v1/query" \
  --data-urlencode 'query=vector(1)'
```

响应中的 `status` 应为 `success`，`data.resultType` 为 `vector`，第一个样本的值为字符串 `"1"`。这个表达式无需写入任何样本。省略 `time` 时，服务端使用当前时间求值。

使用[本地集群](./docs/cluster.md)时，把 `base` 改为 `http://127.0.0.1:8429`，把 `auth` 改为 `run/v05/cluster/auth/101.read.headers`。业务查询发给 `zm-select`，每次请求使用一个租户的 `read` 凭据。

## 查询最近 15 分钟

按[接入指标与看板](./connect.md)配置 Prometheus 后，查询示例抓取任务 `zerometrics` 的状态。这个请求每 30 秒求值一次，起点和终点都在求值序列内，共 31 个时刻。

```bash
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_range" \
  --data-urlencode 'query=up{job="zerometrics"}' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end" \
  --data-urlencode 'step=30s'
```

范围查询返回 `matrix`，每条序列的 `values` 按时间排列。值为 `1` 表示抓取成功，`0` 表示抓取失败。刚启动采集时，前几个时刻可能没有样本。若 `result` 为空，可先去掉 `job` 条件，再检查写入和查询使用的租户是否一致。

- `start` 和 `end` 支持 Unix 秒或 RFC 3339 时间。正数 `step` 决定相邻求值时刻的间隔。
- `rate(http_requests_total[5m])` 中的 `[5m]` 决定每次计算读取的样本窗口。即使 `step=30s`，每次仍会回看 5 分钟。
- 即时向量选择器默认回看 5 分钟。子查询省略步长时默认使用 60 秒。若查询触发租户配额或内存/样本硬预算，参见[查询分析与资源治理](./docs/queries.md)。

## v0.7.0 统一 SoA 执行引擎亮点

- **零旧路径回退**：在 0.7.0 中，`SeriesBatch` 统一覆盖全部向量选择器、动态标量（如 `quantile(scalar(q), x)`）、`timestamp()` 兄弟节点、原生直方图叠加层与分块并发子查询，彻底消除历史标量逐点求值断崖。
- **Morsel 并发与硬预算保护**：高基数聚合采用 Morsel 并发归并，同时严格原子执行 `query_memory_mib` 与 `SAMPLE_LIMIT` 预算检查，避免大查询冲破单机内存上限。
- **属性测试与形式化不变量**：针对 `predict_linear(... offset ...)`、超大标签值（`>= 64 KiB`）、`@` 时间戳 `i64` 边界、经典/原生直方图 `span` 溢出与 `stdvar` 大数缩放等 17 类 PromQL 边界缺陷全部构建确定性自动缩减属性测试（100% 变异击杀）。

## 选择原始数据或汇总数据

**原始指标名始终读取原始样本。** 拉长 Grafana 时间范围或增大步长都不会切换数据层。原始样本过期后，使用 `<原名>:zm:<层名>:<统计量>` 显式查询已保留的汇总。

例如，[tiers.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/tiers.yaml) 为租户 101 保留 72 小时原始样本，另用 `five` 层保存 30 天的 5 分钟汇总。已配置该层并写入相应指标后，可以这样选取数据。

| 要查的数据 | PromQL |
| --- | --- |
| 最近 1 小时原始 CPU 使用率的最大值 | `max_over_time(cpu_usage[1h])` |
| 最近 7 天各个已结束窗口中最高的 CPU 使用率 | `max_over_time(cpu_usage:zm:five:max[7d])` |
| 按服务汇总最近一个 5 分钟窗口的请求增量 | `sum by (service) (requests_total:zm:five:increase)` |
| 从最近一个窗口的原生直方图估算 P95 | `histogram_quantile(0.95, latency_seconds:zm:five:histogram)` |

汇总窗口按 UTC 对齐，结果时间戳取窗口右端点。计数器的 `:increase` 保存实际增量，PromQL 的 `increase()` 还会向窗口边界外推，两者可能不同。查询比默认回看时间更长的汇总窗口时，建议对齐求值时间和步长，或显式使用范围选择器。详见[分级与降采样](./docs/operations.md#分级与降采样)。

## 查询接口

下表中的路径均以 `/api/v1` 开头。表达式可通过 GET 的查询参数或 POST 的表单字段传入。

| 任务 | 方法与路径 | 用法 |
| --- | --- | --- |
| 求值 | GET / POST `/query`、`/query_range` | 传入 `query` 和相应的时间参数 |
| 调试表达式 | GET / POST `/format_query`、`/parse_query` | 分别取得格式化文本和抽象语法树 |
| 查找序列和标签 | GET / POST `/series`、`/labels`、`/label/<name>/values` | 标签名支持 Prometheus 3.x 的 `U__` 转义 |
| 查找指标元信息 | GET `/metadata` | 查看指标类型、帮助文本和单位 |
| Remote Read | POST `/read` | 支持 Snappy 压缩的 `SAMPLES` 以及带 CRC32C 校验的 `STREAMED_XOR_CHUNKS`，见[协议说明](./docs/queries.md#prometheus-remote-read) |

## 兼容范围

引擎支持 UTF-8 引号语法，例如 `{"metric.name", "utf8.label"="val"}`，也支持 `@`、负 `offset`、子查询和原生直方图运算。表达式解析的最大嵌套深度为 128。

- **计数器起始时间**。对于带起始时间的样本，可在请求中添加 `-H 'X-Prometheus-Use-Start-Timestamps: true'`，让 `rate`、`increase` 等运算使用这项信息。可通过 Remote Write v2 写入起始时间。
- **范围修饰符**。`smoothed`（0.7.0 优化为 `O(steps + samples)` 双指针滑动）可用于 `delta`、`increase`、`rate`，`anchored` 还可用于 `changes`、`resets`。两者不能同时使用，也不适用于直方图样本。
- **实验语法**。0.7.0 拒绝 `limitk`、`limit_ratio` 等实验聚合器，`info()`、`mad_over_time()`、`sort_by_label()` 等[实验函数](https://github.com/SamuelSupe/zerometrics/blob/main/crates/zm-promql/src/parser.rs)，以及二元运算的 `fill(...)`、`fill_left(...)`、`fill_right(...)` 修饰符。普通指标名 `fill` 仍可查询。
- **规则与 exemplar**。ZeroMetrics 不执行告警或记录规则，也不存储 exemplar。`/api/v1/rules` 和 `/api/v1/query_exemplars` 对合法请求返回空结果，供客户端探测。

## 复验兼容性与 0-ULP 正确性

ZeroMetrics 0.7.0 在单机、集群与真实裸机 `ninedb-bench` 上均通过了严格的 Prometheus 3.17.0 实时比对（详细数据见[性能对比 · Oracle 章节](./benchmarks.md#oracle)与[构建与验证](./docs/testing.md#promql-正确性)）：

| 检查 | 0.7.0 实测结果 | 核对内容 |
| --- | --- | --- |
| `ninedb-bench` 实时 Oracle 对照 | **156/160 精确 · 160/160 语义一致（0 实质偏差）** | `medium`（68/68）+ `highcard-500k`（88/92 精确 + 4 非确定性并列/`limit` 序）；同期 VictoriaMetrics v1.159.0 存在 54 项实质偏差 |
| [官方语料回放](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compare.py) | **2,977 / 2,977** | 2,559 项结果一致，418 项返回等价错误 |
| [上游合规测试](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compliance.sh) | **660 / 660，零跳过** | 先核对抓取输入，再比较查询结果 |
| [实时差分](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/differential.py) | **681 / 681，零失败** | 对照 Prometheus 3.17.0 的解析、深层表达式、浮点求值、直方图与起始时间行为 |
| Rust 单元与属性测试 | **335 项测试（含多随机种子压测）** | 覆盖全部 74 项修复与 34 项形式化不变量，全量变异测试 100% 击杀 |

按[构建与验证](./docs/testing.md)准备本地 OrbStack Linux 环境后，在仓库根目录依次执行：

```bash
make cluster-setup
make unit
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```

最后三项分别验证 `quorum`、启用分组和索引日志的 `async`，以及一台存储离线时采用动态替补的 `all`。每种场景先由三个工作进程分担 2,977 项语料，再分别用原生下推、原始扫描、Rust 回退三条路径各跑 660 项合规查询。
