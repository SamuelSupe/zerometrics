# ZeroMetrics 0.8.2 单机运维手册

首次部署使用空卷。鉴权、配额、OpenDAL、在线备份和删除步骤见[租户与冷热分层运维](tenancy.md)。

## 第一次部署

在本地 OrbStack Linux 内解包。把数据库目录放在可持久化、支持排他文件锁、原子重命名、文件和目录同步的文件系统上。进程必须能在目录中创建、同步、重命名和删除文件。不要让不同进程打开同一份目录。启动时使用相同版本的二进制和配置。

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
./zerometrics --check-config -c examples/standalone.yaml
./zerometrics -c examples/standalone.yaml --data-dir "$HOME/zerometrics-data"
```

配置校验检查字段、时长、上限和规则。数据文件、端口及已落盘的历史规则在真正启动时检查。未指定的字段继承默认值，未知字段会报错。命令行参数优先。`--init` 只用于新建本地演练密钥。静态监听地址与磁盘目录通过重启加载；`log_level`、基数限额、Exemplars、OIDC/JWT/RBAC 与查询参数支持通过 `SIGHUP` 或 `POST /-/reload` 无中断热重载（见[配置在线热重载](#配置在线热重载sighup--post--reload)）。租户配置仅用于引导，已有卷的策略、配额和权限由持久目录及租户管理 API 控制。

| 配置字段 | 默认值 | 如何调整 |
| --- | --- | --- |
| `data_dir` | `data` | 相对进程工作目录。建议部署时指定绝对路径 |
| `http_addr`、`grpc_addr` | `127.0.0.1:8428`、`127.0.0.1:4317` | 分别是 Prometheus API 与 OTLP/HTTP、OTLP/gRPC 的监听地址 |
| `wal` | `sync` | 可选 `async`，两种模式共用恢复格式 |
| `io_engine` | `auto` | Linux I/O 引擎：`auto`（自动探测原生 `io_uring` 并在受限时回退 POSIX）、`uring`（强制 `io_uring`）、`posix`。也可通过 `--io-engine` 或环境变量 `ZM_IO_ENGINE` 覆盖 |
| `verify_segments` | `footer_and_index` | 启动时校验段脚与索引摘要以缩短冷重启时间；深度巡检可改为 `full`（支持 `--verify-segments`） |
| `segment_compression` | `auto` | `auto`（L0 热段 LZ4、L1+ 压实段并行 Zstd）、`lz4` 或 `zstd`（支持 `--segment-compression`） |
| `flush_interval` | `1s` | 异步同步目标间隔。I/O 阻塞时可能超时 |
| `tenants[].policy.backfill_window` | `2h` | 写入时间下界为接收时间减去该时长。恰好在下界的点可写，已经回收的区间无法重建 |
| `tenants[].policy.raw_retention` | `0s` | 无自动过期。有限保留须大于补写窗口，且至少覆盖补写窗口加最长汇总间隔 |
| `checkpoint_points`、`checkpoint_interval` | 30,000,000、`60s` | 有样本时达到任一条件或 WAL 达到 1 GiB 就触发轮转。检查发生在批次之间 |
| `expected_series` | 65,536 | 字典初始容量估计。已知规模较大时可以提前分配 |
| `max_series` | 20,000,000 | 控制准入。字典 ID 不复用，限额按目录中已登记的标签集计数 |
| `max_request_mib` | 32 | HTTP 请求体与解压后大小、gRPC 解码消息大小。合法范围为 1–128 |
| `max_ingest_mib` | 512 | 进入写队列的批次总内存预算。解码前的连接缓冲区另计 |
| `query_concurrency` | 8 | 同时执行的查询和时序检索数。HTTP 排队计入 PromQL 超时 |
| `query_memory_mib`、`query_max_series` | 256、1,000,000 | 单次查询传给引擎的样本与标签字节预算，以及选择器匹配时序上限。引擎工作区、返回结果和解压缓冲区另计 |
| `query_block_cache_mib` | 2048 | 实例共享的浮点数据页预算，按需增长。长定宽列保留紧凑的 XOR 差值。设为 0 可关闭页复用。淘汰后仍被查询引用的列、哈希表和临时解码内存另计 |
| `query_result_cache` | `true` | 允许在快照边界内复用完整或重叠的历史范围结果。用 `--no-query-cache` 临时关闭，仍可复用存储页 |
| `batch_queries` | `true` | 允许在已通过 Prometheus 类型检查的表达式上批量计算浮点窗口。用 `--no-batch-queries` 临时关闭 |
| `zerolang` | `true` | Linux ARM64 与 x86_64 默认启用 73 个静态验证内核（73×2 = 146 叶函数）。临时对照用 `--no-zerolang` |
| `tenants[].policy.tiers` | `[]` | 按需启用，示例见 [tiers.yaml](../examples/tiers.yaml) |

### 确认、重试和过载

线上批量大小同时受请求体和日志帧限制。一个大请求可能在解析标签或转义元数据后膨胀。服务会在排队前估算最坏情况下的日志大小。超过 256 MiB 预算时，请把请求拆小后再发。Remote Write 对这种情况返回 HTTP 413，OTLP 返回参数错误。

1. 同步模式先同步新字典定义，再追加并同步样本 WAL，发布查询可见版本，最后返回成功。并发写入可共享一次同步。已确认样本在底层同步语义成立和磁盘完好的前提下可恢复。
2. 异步模式先追加 WAL、发布版本并确认，后台按目标间隔调用同步。轮转和正常停机也同步。进程被强杀后，页缓存里的记录可能依然存在。掉电、宿主机崩溃、卷故障会造成不同结果。监控同步间隔和已确认进度之间的差距，不能把 1 秒视为最大丢失窗口。
3. 网络超时或连接中断时，用原标签、原时间戳和原值重发。同一时序在同一毫秒内仅保留一个点。值、类型、时间细节完全相同的重传幂等，同时间戳的不同点会报冲突。对已过补写期的重传也执行时间检查。
4. HTTP 503 和 gRPC `UNAVAILABLE` 表示可重试的过载或存储故障。HTTP 响应包含 `Retry-After: 1`。检查 `/-/ready` 和写队列。使用带抖动的退避，避免无限增加并发。格式、冲突和区间错误应先修正数据。
5. Remote Write 成功返回 204。合法请求中部分样本被拒时返回 400 和首个原因，其余有效样本可能已写入。v2 返回 `X-Prometheus-Remote-Write-{Samples,Histograms,Exemplars}-Written`，其中成功处理的幂等重试不会增加物理点数。OTLP 客户端需读取 `partial_success.rejected_data_points` 和错误信息，避免整批重发已经部分成功的请求。

### 数据接入约定

- 同名指标按完整标签集区分序列。标签按名称字节序排列，空值等同缺失，重复名称被拒绝。每组最多 256 个标签，规范编码最长 65,535 字节。名称和值支持 UTF‑8。包含特殊字符时使用 PromQL 的引号语法。
- 写入 Remote Write 时指定 `Content-Type: application/x-protobuf` 与 `Content-Encoding: snappy` 或 `zstd`（自 v0.8.0 起原生支持有界流式 Zstd 解压；解压炸弹返回 HTTP `413`，不支持或堆叠编码返回 HTTP `415`）。v2 追加 `proto=io.prometheus.write.v2.Request`。支持在 Remote Write v1/v2 与 OTLP 中随指标采集 exemplar（受 `exemplars.mode` 控制：`store`、`drop` 或 `reject`），v2 在 `X-Prometheus-Remote-Write-Exemplars-Written` 返回实际写入条数。自定义桶原生直方图走 v2。配合边缘采集推荐直接使用 [ZeroAgent 0.8.2](zeroagent.md) 默认的 RW v2 + Zstd 推送。
- OTLP 使用原始指标名。资源中的 `service.name` 映射到 `job`，有命名空间时使用 `namespace/service`。`service.instance.id` 映射到 `instance`，其他资源属性加 `resource_`。保留作用域名称、版本、schema URL 和作用域属性。数据点属性使用原名，不能与生成的标签同名。
- 支持 Gauge、Sum、显式桶和指数直方图、Summary。Summary 转为 count、sum 和 quantile 序列，整组冲突按一个输入点拒绝。OTLP 终点按毫秒对齐，另存起点和终点的纳秒细节。同一毫秒内的不同纳秒点会冲突。
- Delta 必须有起点且起点早于终点。相邻区间连续累加，缺口、失效标识、直方图布局变化会重置累计基线。区间重叠会被拒绝。补上缺口后，新查询立即基于修复的时间顺序累加。一个标签集不能在 Delta 与 Cumulative 间切换。不同来源、单位或语义请使用可区分的指标名或标签。

## 分级与降采样

每层独立读取原始数据，按 UTC Unix 时间轴对齐。每个区间左闭右开，结果时间戳为右端点，当前未结束的窗口不返回。每层需唯一的 `name`、正数 `interval` 和至少覆盖一个窗口的 `retention`。各层无需满足倍数关系。

规则的 `metric` 是完整匹配指标名的正则表达式，按配置顺序取第一条命中规则。省略 `group_by` 保留全部原始标签，显式 `[]` 合并为一个组。可用 `kind` 指定指标类型，尤其适用于没有元信息的 Remote Write v1。省略 `stats` 时按类型选择。

| 类型 | 默认统计量 |
| --- | --- |
| gauge | min、max、sum、count、last、last_time |
| counter | first、first_time、last、last_time、increase、resets、count |
| histogram、gaugehistogram | histogram、count、sum |
| 其他或未知 | min、max、sum、count、last |

`first_time` 和 `last_time` 是 Unix 秒。计数器先对每条原始时序处理重置和窗口前的基线，再跨实例相加。`increase` 保存实测增量，不做 PromQL 的窗口外推。计数型直方图保存窗口增量分布，Gauge 直方图取最后一个分布。需要相同桶定义和零阈值才可直接合并。冲突时查询或维护任务返回错误，状态接口记录失败原因。生产中建议用不同标签或规则隔离不同布局。

例如，使用 [tiers.yaml](../examples/tiers.yaml) 时可以查询

```promql
max_over_time(cpu_usage:zm:five:max[24h])
sum by (service) (requests_total:zm:five:increase)
histogram_quantile(0.95, latency_seconds:zm:five:histogram)
```

选择历史窗口时请考虑 PromQL 默认的 5 分钟回看。窗口比回看时间长时，应对齐查询步长与时间边界，或显式使用范围选择器。汇总序列通过指标名 `<原名>:zm:<层名>:<统计量>` 访问，请为派生指标预留这个命名空间。原始数据过期后不会自动用汇总点填充。

补写会使可能受影响的窗口失效。已经开始的查询继续读旧版本，新查询按需重算。只有检查点覆盖来源数据、依赖的窗口已经物化后才允许回收。保留期控制查询可见性，实际删除可因排队或旧快照推迟。修改规则前先备份。已有层的规则、间隔和存储类型不可原地替换或删除。需要新语义时使用新层名，检查 `tier_since` 和 `incomplete_before_ms`。对象层在验证远程版本前会保留所需本地数据，[OpenDAL 示例](../examples/object-storage.yaml)给出了两个独立租户的配置。

## 诊断与监控

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/healthy"
curl -fsS "$base/-/ready"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tsdb"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tiers"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/queries"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/config"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics"
curl -fsS -H @run/local/auth/101.archive.headers "$base/api/v1/status/archive"
```

`/-/healthy` 表示进程存活。`/-/ready` 会检查存储和后台线程。启动恢复期间不接受正常请求。就绪失败时先停止向该实例分发新写入，保留日志和旧目录排查。

- `status/tsdb` 返回字典规模、前 20 个高基数指标和标签、块、WAL、合并积压与存储错误。`status/tiers` 返回每层窗口、最早积压时间、当前任务、按需计算次数和最近失败。
- `status/queries` 展示最多 100 条活跃查询和最近 100 条慢查询，阈值为 1 秒。支持配置阈值和历史长度，按租户列出脱敏表达式、排队和执行耗时、范围、响应大小与状态。详见[慢查询分析与取消](queries.md)。`status/config` 全面脱敏目录、密钥路径与 URL 凭据/查询串并严格按调用租户隔离。`status/buildinfo` 分开返回兼容版本和 ZeroMetrics 版本。
- 检索与辅助接口包括 `/api/v1/series`、`/api/v1/labels`、`/api/v1/label/<标签名>/values`（支持 Prometheus 3.x `U__` UTF-8 编码标签解码）、`/api/v1/metadata`、`/api/v1/format_query`、`/api/v1/parse_query` 与 `/api/v1/query_exemplars`；查询支持 `X-Prometheus-Use-Start-Timestamps: true` 启用 Start Timestamps 语义。使用 `match[]` 和时间范围缩小扫描。Grafana 探测 `/api/v1/rules` 时返回空集合。
- `POST /api/v1/admin/tsdb/checkpoint` 触发并等待检查点，返回最新检查点编号。仅供维护，不必随每个请求调用。

下表省略指标前缀 `zerometrics_`。`_total` 是进程内计数器。进度值包含恢复的基数，重启后用同一进程的样本数比较。

| 用途 | 指标 |
| --- | --- |
| 服务 | up、uptime_seconds、recovery_seconds、index_recovered_series、zerolang_enabled、storage_errors_total |
| 写入 | series、samples_inserted_total、samples_recovered、samples_durable、samples_rejected_total、samples_duplicate_total、samples_late_total |
| 排队与提交 | queue_requests、queue_bytes、queue_rejections_total、group_wait_seconds_total、group_wait_max_seconds、commits_total、commit_seconds_total、commit_max_seconds |
| WAL | wal_active_bytes、wal_appended_bytes_total、wal_syncs_total、wal_sync_seconds_total、wal_sync_max_seconds、wal_sync_duration_seconds（直方图）、wal_periodic_gap_seconds、wal_periodic_max_gap_seconds、wal_periodic_missed_total、rotation_max_seconds |
| 检查点与合并 | checkpoint_pending、checkpoints_total、head_points、head_bytes、block_points、block_bytes、blocks、merges_total、merge_pending_bytes、merge_oldest_seconds |
| 分级 | tier_bytes、tier_windows、tier_pending_windows、tier_eligible_windows、tier_oldest_seconds，按 tier 分组 |
| 查询 | queries_total、queries_active、queries_slow_total、query_errors_total、query_seconds_total、range_cache_hits_total、range_cache_shift_hits_total、range_cache_bytes |
| 原生 `io_uring` | io_uring_enabled、io_uring_submissions_total、io_uring_enters_total、io_uring_read_ops_total、io_uring_read_bytes_total、io_uring_write_ops_total、io_uring_write_bytes_total、io_uring_fsync_ops_total、io_uring_fadvise_ops_total、io_uring_fallbacks_total |
| 批量求值 | batch_queries_total、batch_fallbacks_total、query_block_hits_total、query_block_misses_total、query_block_cache_bytes |

对照某条查询时，先在两个进程关闭范围结果缓存，使用同一检查点的独立副本，在其中一个进程加 `--no-batch-queries`。保持表达式、数据版本、时间戳与步长相同。只想测量机器码内核的作用时，保持批量求值开启，仅在一侧设置 `--no-zerolang`。这三个开关互相独立。

0.8.2 在 Linux ARM64 与 x86_64 双架构上均默认启用 **73 个**静态验证 Zerolang 内核（双架构共 **146 个**叶函数，较 v0.8.1 的 61×2 新增 12 对），覆盖 `MIN2` 字节平面转置、`ZeroAgent` 解析器 SIMD、`SCALED_DOD` 浮点编解码、批量写入与变长列编解码、倒排集合运算、ASCII/JSON 扫描、副本归并、原生直方图 Kahan 聚合以及 0-ULP PromQL 稠密 SoA 向量求值（历史 v0.7 61×2 基线详测见 [Zerolang 优化与性能对比报告 (PDF)](zerolang-optimization-report.pdf)）。以 `profile-kernels` 特性单独编译可以读取 `zerometrics_zerolang_calls_total` 检查实际分派。正式性能对测使用普通发布构建。

### v0.8.2 Zerolang SIMD 扩展（73×2 叶内核）运维速览

| 加速分组 | 新增叶内核（+12×2） | 受益组件与热路径 | 实测增益（OrbStack `aarch64`，0-ULP） |
| --- | --- | --- | --- |
| **#1 `MIN2` 转置** | `transpose_u32/u64`、`untranspose_u32/u64` | `zm-storage` `MiniPageBuilder::finish` / `MiniPageView::decode` | 编码 **4.31×–5.15×**（`458.8–541.6 M/s`）；解码 **1.43×–2.15×**（`362.7–760.9 M/s`） |
| **#2 `ZeroAgent` 解析** | `find_delim4`、`parse_u64_digits` + `zm_ascii` | `zm-agent` 首次 Zerolang SIMD 解析加速 | Graphite **1.55×–1.99×**（`783.1+ MiB/s`）；Influx **1.27×–1.30×**；PromText **1.20×**；OpenTSDB **1.10×**；RW v1 proto **1.01×** |
| **#3 `SCALED_DOD`** | `scaled_dod_check`、`scaled_dod_reconstruct` | `zm-storage` 1,024 点浮点列编解码 | 编码 **1.13×–1.31×**（`286.6 M/s`）；解码 **1.10×–1.60×**（`237.0 M/s`） |
| **#4 `PromQL` SoA** | `dense_extrema`、`dense_binop_f64`、`dense_welford` | `zm-promql` `dense_welford_finite` / `accumulate_extrema` / 逐点算子 | `dense_welford_finite` **1.78×**（端到端 `stddev` **1.26×**）；`accumulate_extrema` **1.24×–1.48×**（`5.4 G/s`）；逐点算子 **1.00×–1.07×** |
| **#5 原生直方图** | `hist_combine_kahan` | `zm-promql` `HistAccumulator::add`（Kahan `sum`/`avg`） | Kahan `sum` **2.08×–2.71×**（`130–145 µs`）；Kahan `avg` **1.41×–1.42×**；无补偿 `add`/`sub` **1.00×** |

`batch_fallbacks_total` 只计入已尝试批量求值、随后转回上游引擎的请求。复杂表达式、显式统计请求等可以直接进入上游引擎。页命中按读取的页计数，每个查询可访问多页。小内存部署建议结合容器内存上限、写入尖峰和实际命中率调整页预算，重启后逐渐预热。缓存、并发查询工作区与写入占用应分别预留空间。

排查延迟时先看客户端从计划发送到完整响应的分位数，再对应服务端同步等待、队列和合并年龄。下面的 PromQL 统计每个实例最近 5 分钟超过 100 ms 的 WAL 同步次数。一次同步可能涉及多个请求。

```promql
increase(zerometrics_wal_sync_duration_seconds_count[5m])
  - ignoring(le) increase(zerometrics_wal_sync_duration_seconds_bucket{le="0.1"}[5m])
```

异步模式下，用 `samples_recovered + samples_inserted_total - samples_durable` 估算已发布但尚未确认同步的点数。轮转也会同步 WAL 并更新持久化进度。`wal_periodic_gap_seconds` 只记录后台周期同步完成之间的间隔，首次从线程启动算起，包含等待首批写入的空闲时间。相邻两次周期同步之间可能已有轮转同步。判断是否持续积压时，结合 `wal_periodic_missed_total`、持久化点数与同步耗时一起看。

`tier_pending_windows` 包含尚未封存的窗口，`tier_eligible_windows` 只统计已具备持久化条件的窗口。若后者持续增长，查看 `lastError` 与磁盘、CPU 余量。

## 停机备份与恢复

ZeroMetrics v0.8.2 永久兼容 `>= v0.7.0` 写入的带租户身份卷（`MINI`/`MIN2` 双读与后台压实无感升级，详见[升级兼容性](upgrade.md)）。WAL 模式、I/O 引擎和 zerolang 开关不改变租户身份。根目录下 `directory/TENANTS`、`directory/AUDIT.log` 与 `directory/LEDGER.{snap,log}` 持有权威租户记录、审计与分片配额账本，每个租户在 `shards/0000/tenants/<id>` 保存字典、段、清单、Exemplars 与日志。在线单租户备份和恢复操作见[独立备份与恢复](tenancy.md#独立备份与恢复)。

1. 暂停上游写入，确认队列排空。请求一次检查点。发送 SIGTERM，等待进程完全退出。
2. 备份整个数据目录、配置及所用二进制的摘要。检查点、字典和 WAL 有共同的版本边界，仅复制其中一部分不能形成有效备份。保留独立副本。启用对象层时仅复制本地卷无法恢复已淘汰的原始块和汇总，必须保护该快照引用的全部远程对象、对应绑定、凭据与密钥，或另外生成独立租户备份。
3. 在新的空目录还原，使用相同版本和配置启动。核对 `/-/ready`、恢复点计数、近期与历史查询，再用单独的探针时序验证读写。切回上游前检查时钟偏差。
4. 遇到异常退出，直接用原目录重启。服务校验清单、字典、页和日志，丢弃活动日志末尾不完整的追加。已完成记录或数据块的校验错误会阻止启动。先保留现场，从完整副本恢复，不要手工截短日志、删掉清单或拼接多个目录。
5. 磁盘不足或写盘错误时，检查文件系统可用空间、权限、系统日志和最后一个检查点。保留当前目录并解决底层故障后重启。重试所有没有收到明确响应的批次，以样本时间和原始内容对账。

## 原生 `io_uring`、段校验压缩与系统包路径

### `--io-engine` 与 `io_uring` 运行时调优

- **优先级**：命令行 `--io-engine auto|uring|posix`（兼容 `io_uring` / `io-uring` 别名）优先于环境变量 `ZM_IO_ENGINE`，两者均优先于 YAML 中的 `io_engine` 字段。
- **内存锁定与文件句柄**：Linux `io_uring` 需要足够的锁定内存与文件描述符上限；生产环境建议在 systemd 单元中配置 `LimitMEMLOCK=infinity` 与 `LimitNOFILE=1048576`，在容器编排中设置 `ulimits.memlock: unlimited`。
- **监控与回退排查**：通过 `/metrics` 关注 `zerometrics_io_uring_enabled`（应为 `1`）、批提交效率 `rate(zerometrics_io_uring_submissions_total[5m]) / rate(zerometrics_io_uring_enters_total[5m])`，以及 `zerometrics_io_uring_fallbacks_total`（健康状态应恒为 `0`）。若容器 seccomp 策略限制了 `io_uring_setup`，默认 `auto` 模式会平滑回退至 POSIX 并记录警告，显式 `--io-engine uring` 则会拒绝启动以便提前发现环境问题。

### `--verify-segments` 与 `--segment-compression`

- **`--verify-segments footer_and_index|full`**（YAML `verify_segments`，默认 `footer_and_index`）：`footer_and_index` 在启动时校验段尾与索引完整性（百万序列冷重启约 103–133 ms）；若发生过存储介质故障需做深度全页巡检，可临时指定 `--verify-segments full` 重启校验。
- **`--segment-compression auto|lz4|zstd`**（YAML `segment_compression`，默认 `auto`）：`auto` 在 L0 热段使用 LZ4 换取最高写入吞吐，在 L1+ 合并压实时自动切换并行 Zstd 降低占盘；极度敏感于磁盘容量时可显式指定 `zstd`，偏重低 CPU 解压时可指定 `lz4`。

### 系统包（`.deb` / `.rpm` / `install.sh --systemd`）标准目录布局

通过官方 `.deb`、`.rpm` 或 `scripts/install.sh --systemd` 安装后，默认采用以下标准化运维路径：

| 用途 | 标准路径 |
| --- | --- |
| 可执行文件 | `/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zeroagent,zmmigrate}`（`install.sh` 默认 `/usr/local/bin`；`zeroagent` 亦可独立安装） |
| 主配置文件 | `/etc/zerometrics/zerometrics.yaml`（包升级保留本地修改） |
| 环境变量文件 | `/etc/default/zerometrics`（默认 `ZM_IO_ENGINE=auto`、`RUST_LOG=info`） |
| 数据与日志目录 | `/var/lib/zerometrics`、`/var/log/zerometrics`（属主 `zerometrics:zerometrics`） |
| systemd 服务单元 | `/lib/systemd/system/zerometrics.service`（RPM 位于 `/usr/lib/systemd/system/`）及集群角色单元 `zerometrics-{storage,insert,select}.service` |

## 内嵌 Web UI、Exemplars、基数治理与配置热重载

### 内嵌单二进制 Web UI（零外部 CDN）

- 服务默认在 `GET /`、`GET /ui`、`GET /ui/` 提供单二进制内嵌控制台，零外部脚本与字体依赖，强制采用精确 **SHA-256 CSP**（零 `'unsafe-inline'`、`object-src 'none'`），可直接运行于完全离线/隔离网络环境，不影响任何 `/api/v1/*`、`/v1/metrics`、`/-/healthy`、`/-/ready`、`/-/reload` 或 `/metrics` 接口。
- 顶栏支持可选 `X-Scope-OrgID` 与 `Bearer Token`（仅存于浏览器 `sessionStorage`）及深浅色主题切换，内置 5 个视图：**PromQL Explorer**（即时/范围/Exemplars 查询、指标与标签自动补全、交互式 SVG 折线图与图例）、**Cardinality Analyzer**（`/api/v1/status/tsdb` 与 `/api/v1/status/cardinality`）、**Queries**（活跃/慢查询与一键取消）、**Cluster & Archive**（环拓扑、扩缩容进度、冷热归档与配额用量）、**Config & Reload**（脱敏配置与在线热重载）。

### Exemplars、TSDB 状态与细粒度基数限流

- **Exemplars**：通过 `exemplars: { mode: store|drop|reject, max_entries: 100000, retention: 6h }` 配置有界环形存储并原子持久化至 `exemplars.bin`。支持 Remote Write v1/v2 与 OTLP HTTP/gRPC（自动将二进制 `trace_id`/`span_id` 转为十六进制），通过 `GET/POST /api/v1/query_exemplars` 返回兼容 Prometheus 规范的结果。
- **TSDB 与基数诊断**：`GET /api/v1/status/tsdb?limit=10` 返回 Prometheus 规范的 `headStats`、`seriesCountByMetricName`、`labelValueCountByLabelName`、`memoryInBytesByLabelName` 与 `seriesCountByLabelValuePair`；`GET /api/v1/status/cardinality` 返回实时生效的限流规则、分项拒绝计数与 Top 异常指标/标签。
- **细粒度基数隔离**：`cardinality` 支持 `max_series_per_metric`、`max_values_per_label`、`max_label_names_per_series`、`max_label_value_len` 及按指标/标签覆盖（`metric_limits`、`label_limits`）。超限指标按序列独立拒绝，不阻塞同批次健康指标或已有序列写入。

### 配置在线热重载（`SIGHUP` + `POST /-/reload`）

- 支持向进程发送 `SIGHUP` 信号或调用鉴权后的 `POST /-/reload`（空请求体从 `--config` 磁盘重载，或携带 `<= 4 MiB` JSON/YAML 局部补丁），并发请求经互斥锁串行化并严格执行**先全量校验、后原子切换**：若新配置存在语法/语义错误或试图在线切换 `trusted_gateway_mtls` 模式，返回 HTTP `400`/`413`/`422`，现有运行状态保持 100% 不变。
- 支持零中断热更新 `log_level`（基于 `tracing_subscriber::reload` 动态生效）、`cardinality` 限流规则、`exemplars` 模式与容量、OIDC/JWT/RBAC 校验器（无损复用 JWKS 缓存）以及 `slow_query_ms`、`query_timeout_ms`、`query_history` 等运行参数。
- 新增 Prometheus 指标：`zerometrics_config_last_reload_successful`、`zerometrics_config_last_reload_success_timestamp_seconds`、`zerometrics_config_reloads_total`、`zerometrics_exemplars_{stored,ingested,dropped,rejected}_total`、`zerometrics_cardinality_rejected_{metric,label,shape}_total`。
