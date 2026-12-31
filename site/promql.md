# Prometheus 3.17.0 标准 PromQL 100% 兼容

ZeroMetrics 0.6.0 的 PromQL 引擎由纯叶 crate `crates/zm-promql` 原生实现（**零 Go 运行时 / 零 CGO 依赖**），以 **Prometheus 3.17.0** 默认标准特性为基线，在单机和 Shared Nothing 分布式集群的所有写入确认模式下均实现 100% 标准兼容与 0-ULP 精度对齐。

<div class="zm-kpi-grid">
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">官方差分语料 (compare.py)</div>
    <div class="zm-kpi-value">2,977 / 2,977</div>
    <div class="zm-kpi-sub">2,559 结果一致 + 418 等价错误一致 · 零差异</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">上游合规测试 (compliance.sh)</div>
    <div class="zm-kpi-value">660 / 660</div>
    <div class="zm-kpi-sub">0 跳过 (skipped=0) · 单机与集群全量通过</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">实时进程差分 (differential.py)</div>
    <div class="zm-kpi-value">681 / 681</div>
    <div class="zm-kpi-sub">上游解析 428 + DoS 4 + 严格求值 223 + Start TS 26</div>
  </div>
  <div class="zm-kpi-card">
    <div class="zm-kpi-label">集群 3 模式 × 3 路径</div>
    <div class="zm-kpi-value">100% 全通</div>
    <div class="zm-kpi-sub">quorum / async / handoff × 下推 / 原始 / 纯 Rust 回退</div>
  </div>
</div>

## 原生 Rust 引擎核心能力

`crates/zm-promql` 在进程内完成词法分析、语法解析、静态类型检查、求值、表达式格式化与 Remote Read 编解码，彻底消除跨语言桥接与内存拷贝：

| 能力领域 | 实现细节与协议覆盖 |
| --- | --- |
| **HTTP API v1 完整接口** | `GET` / `POST /api/v1/query`、`/api/v1/query_range`、`/api/v1/format_query`、`/api/v1/parse_query`、`/api/v1/series`、`/api/v1/labels`、`/api/v1/label/<name>/values`、`/api/v1/metadata` |
| **Prometheus 3.x UTF-8 与 `U__` 解码** | 完整支持 UTF-8 引号指标与标签名语法（`{"metric.name", "utf8.label"="val"}`）以及 `/api/v1/label/U__.../values` 路径中的 Prometheus 3.x `U__` 编码标签解码 |
| **Start Timestamps 支持** | 完整支持 Remote Write v2 Start Timestamp 写入与存储，以及查询请求头 `X-Prometheus-Use-Start-Timestamps: true`（覆盖单样本 `rate`/`increase`、OTel 未知 ST、Delta 计数器、重叠告警、`irate`/`resets` 与 `anchored`/`smoothed`） |
| **范围修饰符与子查询** | 完整支持 `@` 修饰符、负 `offset`、`anchored` / `smoothed` 修饰符、任意嵌套子查询与严格边界外推语义 |
| **原生指数直方图** | 完整支持原生 FloatHistogram 算术（加减乘除与标量缩放）、`rate`/`increase`、重置检测、`histogram_quantile` / `histogram_fraction` / `histogram_avg` / `histogram_sum` / `histogram_count` 与自定义桶 |
| **Remote Read 协议** | `POST /api/v1/read` 同时支持 Snappy 压缩 `SAMPLES` 与带长度及 CRC32C 校验的 `STREAMED_XOR_CHUNKS`（支持原生直方图与 StaleNaN） |
| **精度与安全防线** | 4 路锁步 `kahan_sum` / `welford_var4` / `linear_regression` 保持 0-ULP 与 Prometheus 3.17.0 位级一致；解析器强制 `MAX_AST_DEPTH = 128`，抵御数千层深度嵌套表达式导致的栈溢出 DoS |

## 四层兼容性验证矩阵

ZeroMetrics 的兼容性并非抽样测试，而是直接拉起真实 **Prometheus 3.17.0** 二进制作为实时 Oracle 进行全量比对：

| 验证套件 | 对应命令 | 规模与覆盖范围 | 实测结果 |
| --- | --- | --- | --- |
| **1. 官方测试语料回放** | `tests/compat/compare.py` | 回放 Prometheus 3.17.0 官方全量测试夹具（含补充窗口、函数与错误语义），比对 HTTP 状态码、结果集合、浮点精度、告警/提示与样本统计 | <span class="zm-badge zm-badge-win">2,977 / 2,977 PASS</span><br>（2,559 match + 418 matching_error） |
| **2. 上游 PromQL 合规套件** | `tests/compat/compliance.sh` | 运行上游 Prometheus PromQL Compliance 套件，先核对实际抓取输入，再逐条校验 660 条标准合规查询，禁止任何跳过 | <span class="zm-badge zm-badge-win">660 / 660 PASS</span><br>（skipped = 0） |
| **3. 实时 Prometheus 差分** | `tests/compat/differential.py` | 直接对照实时 Prometheus 3.17.0 进程：上游 `parse_test.go` & `unquoted_utf8_test.go`（428 项）、深度嵌套 DoS 探测（4 项）、严格精确浮点串核心求值（223 项）与 `--enable-feature=st-storage` Start Timestamps（26 项） | <span class="zm-badge zm-badge-win">681 / 681 PASS</span><br>（failures = 0） |
| **4. 分布式集群三模式** | `make cluster-compat`<br>`make cluster-compat-async`<br>`make cluster-compat-handoff` | 覆盖 `quorum` 同步多数、`async + grouped_log + indexed_log` 异步与 `all` 单机故障动态替补三种集群模式；每种模式下依次对 **原生窗口下推**、**禁止下推原始扫描** 与 **纯 Rust 回退** 三条路径执行全量 2,977 语料 + 3×660 = 1,980 合规查询，并校验输入等价性（`inputs.go`） | <span class="zm-badge zm-badge-win">3 模式 × 3 路径全通</span><br>（0 差异 · 0 跳过） |

## 实验性特性透明声明（与 Prometheus 默认行为对齐）

Prometheus 3.17.0 将若干尚在演进中的函数与语法置于显式 `--enable-feature=...` 开关之后，**在默认配置下保持关闭**。ZeroMetrics 0.6.0 与 Prometheus 3.17.0 默认模式保持 100% 行为对齐——在解析阶段显式识别并拒绝未启用的实验性特性，避免出现静默语义偏差。

| 上游 Prometheus Feature Flag | 涉及语法 / 函数 | 默认状态（Prometheus 3.17.0 & ZeroMetrics 0.6.0） | 说明 |
| --- | --- | --- | --- |
| `--enable-feature=promql-experimental-functions` | 聚合器：`limitk`、`limit_ratio`<br>函数：`info`、`integral`、`histogram_quantiles`、`min_of`、`max_of`、`mad_over_time`、`sort_by_label`、`sort_by_label_desc`、`end`、`start`、`range`、`step`、`double_exponential_smoothing`、`holt_winters`、`ts_of_first_over_time`、`ts_of_last_over_time`、`ts_of_max_over_time`、`ts_of_min_over_time`、`start_timestamp` | <span class="zm-badge zm-badge-rust">默认禁用</span> | 按 Prometheus 默认模式返回标准 400 错误并明确提示需启用实验性特性 |
| `--enable-feature=promql-binop-fill-modifiers` | 二元运算填充修饰符：`fill(...)`、`fill_left(...)`、`fill_right(...)` | <span class="zm-badge zm-badge-rust">默认禁用</span> | 仅拒绝作为修饰符的 `fill(...)` 形式；普通裸指标名（如 `other + fill`）保持完全合法 |
| 非核心存储/告警范围 | 内置告警/记录规则评估器、Exemplar 存储 | <span class="zm-badge zm-badge-info">不内置</span> | `/api/v1/rules` 与 `/api/v1/query_exemplars` 返回兼容的空结果集以配合 Grafana 自动探测 |

::: tip 关于历史降采样查询
ZeroMetrics 始终保证使用**原始指标名**执行 PromQL 时只读取原始精度样本，不做静默降采样替代；物化后的历史汇总通过显式命名空间 `<原名>:zm:<层名>:<统计量>` 查询，兼顾 100% 语义可预测性与长周期查询效率。详见 [单机运维手册 · 分级与降采样](/docs/operations#分级与降采样)。
:::

## 本地复验命令

在 OrbStack Linux 开发环境中，可通过以下目标一键复跑全量单机与三模式集群 PromQL 兼容性验证：

```bash
# 单机：2,977 官方语料 + 660 合规（0 跳过）+ 681 实时 Prometheus 3.17.0 差分
make compat

# 集群：三模式（同步多数 / 异步分组日志 / 单机离线动态替补）× 三路径全量验证
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```

相关文档：[查询分析、取消与资源治理](/docs/queries) · [构建与全量验证](/docs/testing) · [数据路径与 Zerolang 内核](/docs/architecture)
