# 查询分析、取消与资源治理

单机和集群查询入口都支持纯 Rust PromQL 即时/范围查询（`/api/v1/query`、`/api/v1/query_range`）、Exemplars 查询（`/api/v1/query_exemplars`）、表达式格式化与 AST 解析（`/api/v1/format_query`、`/api/v1/parse_query`）、Prometheus 3.x `U__` UTF-8 标签名解码（`/api/v1/label/<名称>/values`）、Start Timestamps（请求头 `X-Prometheus-Use-Start-Timestamps: true`）以及 Prometheus Remote Read。每个请求带一个租户 ID 和相应凭据。自 v0.8.0 起支持企业级 OIDC/JWKS 与零绕过标签级 RBAC（在 `RangeCache` 查表前自动向 AST 注入标签约束，统一覆盖查询、序列、标签、元数据、Exemplars 与 Remote Read，详见[租户运维](tenancy.md)）。查询及上述只读接口使用 `read`，诊断与取消需要同一租户的 `operate`（标签受限角色禁止访问不可过滤的租户级诊断端点）。集群可以在另一台 `zm-select` 上查看和取消。

## v0.8.2 查询引擎 Zerolang SIMD 向量化加速（73×2 扩展）

- **PromQL 稠密 SoA SIMD 叶内核（`dense_extrema`、`dense_binop_f64`、`dense_welford` + 零拷贝 `dense_welford_finite`）**：在 OrbStack Linux `aarch64`（`a1990e7`，0-ULP 逐位一致）下，零拷贝 `dense_welford_finite` 提速 **1.78×**（4,096×240 耗时 `1,650 → 925 µs`，端到端 `stddev` 较 v0.8.1 基线提速 **1.26×**），`accumulate_extrema` 提速 **1.24×–1.48×**（**`5.4 G/s`**），`m * 2.5 + 1.0` / `a / b` 保持 **1.00×–1.07×**（门控短切片零 FFI 税）。
- **原生直方图 Kahan SIMD 合并（`hist_combine_kahan`）**：`HistAccumulator::add` 的 Kahan 补偿 `sum` 提速 **2.08×–2.71×**（2k×160 桶 `130–145 µs`）、`avg` 提速 **1.41×–1.42×**；无补偿 `FloatHistogram::add`/`sub` 保持内联特化快路径 **1.00×**（零回退）。

## v0.8.1 查询引擎与并发治理强化

- **流式波次内存退还与 Wave-1 自适应调度（消除高基数 422 误报 OOM）**：`eval_fused_morsel_agg` 与 `eval_fused_morsel_topk`（`050e27c`）在每波折叠释放瞬态输入/输出后立即退还 `query_memory_mib` 瞬态配额，并基于首波实测单序列开销动态调整后续波次大小。在默认 `256 MiB` 配额下彻底消除 100k–500k 高基数 `sum`/`avg`/`quantile`/`topk`、W1 33.3h 稠密范围查询及 W4 全部原生直方图 60 步查询的 HTTP 422 误报 OOM（W1–W4 查询峰值 RSS 下降 **-42.4% ~ -80.3%**）。
- **无退化 `stats=all` 与流式 `limit` 标签扫描**：带 `stats=all` 的诊断查询继续沿用列存与 Morsel 融合快路径（W3 `neg_ns` 提速 **46.7×**：`406.9 → 8.7 ms`，W2 提速 **21.5×**）；`/api/v1/label/<名称>/values?limit=N` 改为流式提前截断（W2 `limit=100` 温查提速 **17.0×**：`6.11 → 0.36 ms`）。
- **重型算子与序列化并行化**：并行化原生直方图 `fold_mixed` 折叠、波次局部堆归并 `topk`/`bottomk`、`join` 键拼装、`label_replace` 以及 JSON 大结果集并行排序。
- **独立元数据并发泳道（`meta_queries`）与无死锁单飞冷读**：HTTP 层为 `/api/v1/labels`、`/api/v1/label/*/values`、`/api/v1/series`、`/api/v1/metadata` 及 `/api/v1/query_exemplars` 分配独立有界并发泳道 `meta_queries`，避免重型 PromQL 饿死仪表盘下拉与 Exemplar 检索（W7 混合负载下元数据吞吐 **3.81×**、`label/pod/values` p50 降 **10.5×**、`query_exemplars` p50 降 **2.68×**）。同时 `Blocks` 页缓存消除跨波次 AB-BA 与 Rayon 工作窃取死锁（`2263390`，冷查精确 `17× → 1×` 单飞去重），并在 `>8` 核宿主机上自适应扩展纯叶解压池 `decode_pool()`（最高 32 线程，`050e27c`）。

## 找出慢查询

```bash
base=http://127.0.0.1:8429
auth=run/v05/cluster/auth/101.operate.headers
curl -fsS -H @"$auth" "$base/api/v1/status/queries"
curl -fsS -H @"$auth" "$base/api/v1/status/usage"
```

单机改用 8428 和 `run/local/auth`。状态接口返回 Prometheus 风格的 `data` 对象。

| 字段 | 用法 |
| --- | --- |
| `active`、`activeCount` | 查找 `queued`、`running`、`canceling` 状态的请求，列表有长度上限，计数包含未展开项 |
| `recent`、`slow` | 近期结束的请求与达到慢查阈值的请求，按开始时间倒序列出 |
| `slowGroups` | 按指纹汇总当前返回的慢查询，按 `totalMs` 降序排列，含 `count` 和 `maxMs` |
| `gateways`、`partial`、`missingGateways` | 判断诊断覆盖范围。入口失联时仍可返回其他入口的历史，业务查询的完整性要求不变 |
| `completedCount`、`slowCount`、`canceledCount`、`timeoutCount`、`rejectedCount`、`disconnectedCount` | 当前跟踪器的累计计数，不随列表截断而减少 |

每条记录带请求 `id`、`kind`、开始时间、总耗时、排队时间、执行时间、HTTP 状态与返回字节数。结合 `selectors`、`selectedSeries`、`selectionBytes`、`cacheHit` 和 `rangeMs` 判断是范围过宽、并发不足还是读取成本过高。排队时间包含准入前的准备，执行耗时不包含客户端收完响应体的时间。计数随进程重启或跟踪器重建而重置，长期分析需要外部采集。表达式摘要会去掉注释、遮蔽字符串并截短，指标名、标签名和数值仍可能出现。

## 取消单条查询

用 `active[].id` 替换下方变量。原请求返回的 `x-zerometrics-query-id` 也可用于事后对照。

```bash
id='select-a.0123456789abcdef0123456789abcdef'
curl -fsS -X POST -H @"$auth" "$base/api/v1/admin/queries/$id/cancel"
```

成功返回 `canceled: true`，表示已发出取消信号。等待或执行中的原请求返回 503，`errorType` 为 `canceled`。超时返回 503 和 `timeout`。取消会中止后续扫描，正在阻塞的操作须退出后才归还其执行许可。客户端断连和租户撤权也会触发退出。格式错误返回 400，已结束的请求和其他租户的 ID 返回 404，目标入口不可达返回 503。遇到原查询恰好结束的竞态，以原响应和 `recent` 为准。

## 配置限额

以下是配置片段。合入已有节点配置，集群通过签名配置发布分配新的入口份额，单机通过租户管理接口更新配额；`slow_query_ms`、`query_timeout_ms` 与 `query_history` 还支持通过 `POST /-/reload` 或 `SIGHUP` 零中断热重载（见[单机运维](operations.md)）。除 `node_resources` 所列默认值外，其余数字为配置示例。

```yaml
node_resources:
  query_queue_capacity: 1024
  query_timeout_ms: 120000
  slow_query_ms: 1000
  query_history: 100
tenants:
  - id: "101"
    name: observability
    quotas:
      concurrent_queries: 8
      queued_queries: 32
      query_queue_timeout_ms: 500
      query_timeout_ms: 15000
      query_max_range_ms: 604800000
      query_max_points: 11001
      query_max_response_bytes: 16777216
      query_max_series: 200000
      query_max_samples: 20000000
      query_memory_mib: 128
      cold_read_requests: 10000
      cold_read_mib_per_second: 100
```

节点队列与租户上限同时生效。集群按查询入口身份分配并发和排队份额，`strict_static` 不借用离线入口的余额，`elastic_local` 允许本地突发。查询 `/api/v1/status/usage?local=true` 可核对各入口的本地账本。准入等待受排队上限和总期限约束。请求、租户、节点和当前授权期限取最早者。单条请求不能放宽服务端约束。超出配额时看 429 和 `status/usage` 的 `ledger.rejected`。排查内存时还需计算同时执行的查询、缓存、块解压、序列标签与运行时开销，单请求预算不能视为进程总内存上限。

`query_max_range_ms` 控制 PromQL 求值起止跨度或每个 Remote Read 子请求的时间范围。`query_max_points` 对 PromQL 限制求值时间点数，对 Remote Read 限制各子查询累计样本数。长回看函数实际读取的输入仍受样本、序列、冷读和内存预算约束。`query_max_response_bytes` 限制成功响应大小，不会返回截断的成功结果。

## Prometheus Remote Read

访问 `POST /api/v1/read`。请求类型为 `application/x-protobuf`，正文使用 Snappy block 编码的 `prompb.ReadRequest`。起止时间以毫秒表示，两端都包含。按客户端可接受顺序支持 `SAMPLES` 和 `STREAMED_XOR_CHUNKS`，前者返回 Snappy 压缩的 `ReadResponse`，后者返回带长度及 CRC32C 的 `ChunkedReadResponse` 帧。支持原生直方图和 Stale NaN。为保证覆盖和响应预算，服务端在成功返回前验证整次结果。迁移历史时应按范围分窗，见[迁移说明](migration.md)。

## 冷读阻塞时的排查

每个存储节点为 `status/archive` 和 `status/usage` 共用两个独立的状态查询名额。这些调用只访问本地清单和计数器，仍检查租户权限、快照覆盖和返回预算。冷读请求占满 `resources.query_concurrency` 时也可检查 `shards[].replicas[]`，按节点查看 `inFlightReads`、`joinedReads` 和 `repairRequired`。相同下载由多个请求共享时，每个请求独立取消，直到最后一个请求退出才释放对应下载。下载请求数按实际参与的物理副本计量。

启用租户冷读计量后，可以从三个环节核对一段没有重启的时间内的增量。先确认各槽返回的 `replicaCount` 完整，等 `inFlightReads` 和在途查询都归零，再分别求和。

| 环节 | 请求数 | 字节数 |
| --- | --- | --- |
| `status/usage` 的租户账本 | `ledger.chargedRequestsTotal` | `ledger.chargedColdBytesTotal` |
| `status/archive` 中各物理副本收到授权 | `approvedRequests` | `approvedBytes` |
| 各物理副本的对象下载 | `requests` | `downloadedBytes` |
| 读取原始块进行汇总、校验等后台维护 | `maintenanceRequests` | `maintenanceDownloadBytes` |

授权发生在实际下载之前。账本写入成功到存储端收到授权之间断连，或收到授权后取消查询，可能使前三项有差异。失败、取消和重启要单独核对。每个物理副本的计数随进程及绑定的生命周期变化，不能跨重启直接相减。缓存命中和共享同一次下载的等待者不会重复计费。后台维护使用独立限速和计数。
