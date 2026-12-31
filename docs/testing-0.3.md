# 构建、回归与性能复测

> 历史材料，保留原版本的设计、操作或验证条件。当前版本请查阅 [0.4 集群架构](cluster-design.md)、[运维手册](cluster.md)和[验证说明](testing.md)。

所有命令在本地 OrbStack Linux 运行。从源码仓库根目录开始，确保 `systemctl --user`、cgroup v2、CPU 和内存控制器可用。宿主机仅用于文件编辑和浏览器访问。不要把测试目录指向现有数据库。

## 0.3.0 功能验收

在 OrbStack Linux 内执行 `make cluster-setup`，按[0.3.0 验证记录](validation-0.3.md)准备 MinIO，再执行 `make verify-03`。它依次执行单机、集群、PromQL、多租户、归档、崩溃恢复和对象后端用例。独立目标为 `make tenancy-check`、`make object-check`、`make tenant-faults` 和 `make minio-check`。多租户用例使用全新密钥和目录，集群采用索引日志。`tenancy-check` 注入一次已提交的配额响应丢失，核对两路写入、换主和恢复后的账本。`cluster-check` 暂停主副本或两个跟随者落盘，验证没有提前确认，并在收到确认后立即强停三个存储节点检查恢复。它还会让所有投票节点暂停同步 2.6 秒，检查两个入口的并发请求在恢复后能否完成。`object-check` 包含真实快照保护期等待。吞吐对比、每轮时长和迁移期写入 P99 不作为本次放行条件。

## 0.3.0 多租户冷热混合负载

在 OrbStack Linux 内执行 `make cluster-setup`，按[功能验证说明](validation-0.3.md)准备 Docker 和 MinIO。压测报告、集群数据和 WAL 使用 `$ZMBASE/reports` 所在的持久卷。建议预留至少 60 GiB 磁盘空间，选择独立的报告名，并避免与高内存或大批量刷盘任务同时运行。其他测试工具默认使用系统临时目录。若该目录是容量受限的 tmpfs，可以像下例一样指定持久盘路径。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export TMPDIR="$ZMBASE/perf-tmp"
mkdir -p "$TMPDIR"
make cluster-tiered CLUSTER_TIERED_NAME=hot-cold-1m
make cluster-tiered CLUSTER_TIERED_NAME=hot-cold-1020k CLUSTER_TIERED_ARGS="--headroom"
python3 bench/cluster/check_tiered.py "$ZMBASE/reports/hot-cold-1m.json"
```

将 `REPORTS` 指向另一持久卷即可测试该路径上的数据文件和 WAL，其他参数保持不变。例如在 OrbStack Linux 中进入共享目录下的仓库，先用 `findmnt -no FSTYPE -T "$PWD"` 确认挂载类型，再执行 `make cluster-tiered REPORTS="$PWD/out/tiered-volume" CLUSTER_TIERED_NAME=hot-cold-1m`。勿将压测目录放在内存盘上。

每轮新建 3 个存储、2 个写入口、2 个查询入口和独立 MinIO。两个租户各 500 万条时序，使用相同标签、不同历史值。注册时给每条时序附加 3 个较早点。首个窗口在每个分片完成对象发布和本地驱逐后，按目标速率预热 10 秒，再用公共时钟计时 300 秒。计时期间还会封存两个窗口。每 10 秒发出 50 个时间范围查询，每 2 秒从两个租户各发出一个冷查询。详见[负载及首轮结果](cluster-performance-0.3.md)和[同步落盘与持续吞吐复测](cluster-stability-0.3.md)。

- 标准轮固定每秒发出 100 万点。公布窗口内确认数、窗口结束后返回的点数和包含尾部等待的速率。延迟从计划发送时刻计算，包含客户端排队。
- `--headroom` 固定每秒发出 102 万点，活跃时序数保持不变。额外要求两种确认速率都达到每秒 100 万点。两轮各自记录结果。
- `--cold-pools N` 可缩小实际跨越冷窗口的历史集合，每个租户每组 1,000 条时序，默认 5,000 组。较小集合仅用于定位问题。使用 `--commit-batch-us`、`--checkpoint-mib-per-sec` 和 `--working-set-mib` 可分别指定提交合并窗口、检查点限速和每节点工作集软预算。压测工具默认使用 4000 微秒、80 MiB/s 和 2048 MiB。
- 完整写入时间线生成 `stability`。合并两租户的回包时刻，按回包事件滑动，计算任意连续 1 秒和 10 秒的最低确认速率、最长无确认间隔和计划已到期但未确认的样本峰值。整轮确认数使用发送器纳秒计时，滑动统计由微秒级延迟推算。归档状态探测失败会记录在 `monitor_errors` 并令该轮失败。后续探测继续使用上一已确认远程可读的窗口，直到所有分片确认新窗口已发布和驱逐。
- `trace` 包含各进程 CPU 时间、RSS、换出字节和主缺页次数、发送器资源使用、虚拟机 CPU 和换页计数、同步落盘与复制指标。块设备可见时另有物理 I/O 统计。`*.phases.log` 保留慢同步、检查点、日志轮转、目录授权重试、对象能力探测的临时读取重试与窗口发布记录。
- 压测后等待三副本应用一致，强制结束并重启所有存储进程，再核对原始样本、冷窗口、恢复后的租户用量以及重启探针。预填、预热和故障恢复核对的耗时均单列。发送器原始轨迹与汇总文件须放在同一目录。

## 集群验证

通过 OrbStack Linux 安装 Rust、Go、C 工具链、Protobuf 编译器 `protoc`、Python 3.11+、venv、OpenSSL、curl、flock 和 Make。所有测试创建独立数据目录，实际协议测试使用固定版本的 Prometheus 和 OpenTelemetry Collector。若仅验证集群，可以只安装集群工具。

```bash
make cluster-setup
make cluster-smoke
make cluster-check
make cluster-check ZM_INDEXED_LOG=1
make cluster-compat
make cluster-compat ZM_INDEXED_LOG=1
make cluster-load CLUSTER_SECONDS=15
```

- `cluster-smoke` 用普通发布构建执行 64 分片三副本读写与重启。
- `cluster-check` 使用独立的 `cluster-test` 构建，执行[多进程故障与协议测试](../tests/cluster/run.sh)。故障开关与内核调用计数仅在测试构建中启用。需要调查单项时，可给对应脚本传入 `--work-dir` 指向一个新目录来保留现场。
- `cluster-compat` 使用普通发布构建执行 Prometheus 3.17.0 全量差分与三套上游合规测试。输出在 `$ZMBASE/reports/cluster/`。三个差分任务各自建立新集群和参考实例。
- `cluster-load` 使用普通发布构建运行[混合读写与强杀后核对](../bench/cluster/run.py)，在 `$ZMBASE/reports/cluster-load.json` 记录参数、二进制摘要、资源采样、ACK 和逐点检查结果。默认计时 15 秒，支持 1 至 300 秒。计时不含启动、预热、等待所有副本追平和恢复核对。报告的 `drain`、`recovered_drain` 分别记录发送结束后与重启探针写入后的逐节点收敛情况。连续两次观测全部分片的提交、应用位置、点数和主副本一致，才算追平。

单独验证[检查点与主副本切换](checkpoint-leader-0.3.md)时，在本地 OrbStack Linux 使用以下命令。三个投票副本之外还配置一个离线备用节点，用于验证取消迁移时旧代次的请求会失败。测试沿用默认选举参数，使用真实进程和本地临时卷。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
make tenant-bin
bin="$CARGO_TARGET_DIR/cluster-test/zerometrics"
for layout in 0 1; do
  ZM_INDEXED_LOG="$layout" "$ZMBASE/py/bin/python" -u tests/cluster/checkpoint.py --binary "$bin" --shards 2 --extra 1
done
"$ZMBASE/py/bin/python" -u tests/cluster/durability.py --binary "$bin" --shards 1
```

`checkpoint.py` 检查慢映像写入时的心跳、读写与屏障位置，覆盖旧路由、切主、强杀、挂起、失去多数派和重启后的逐点核对。`durability.py` 额外停在发布映像引用的日志帧写入后、同步前，要求命令仍在等待。只有故障注入构建会识别暂停标记。

默认使用原布局，`ZM_INDEXED_LOG=1` 在新建的测试卷开启索引日志。`durability`、`indexed` 和 `rotation` 三个场景总是新建索引日志卷。按顺序运行两个布局的兼容测试，切换前另存 `reports/cluster/`，避免后一次覆盖。下面的命令重现四读客户端的迁移测试，`BIN` 指向本版测试二进制。

```bash
for shards in 8 64; do
  for planned in 1 0; do
    ZM_INDEXED_LOG=1 ZM_MOVE_READERS=4 ZM_PROBE_INTERVAL=0.012 ZM_MOVE_POOLS=250 \
      ZM_PLANNED_ONLY=$planned ZM_MIGRATION_REPORT="move-$shards-$planned.json" \
      "$ZMBASE/py/bin/python" tests/cluster/migration.py --binary "$BIN" --extra 3 --shards "$shards"
  done
done
```

测试时 `ZM_PLANNED_ONLY=0` 会在迁移中强杀并重启目录主节点。省略 `ZM_MOVE_POOLS` 将跳过额外的历史预填。0.3.0 仅使用新卷和相同协议的可执行文件。下面的容量场景按需另行执行。

### 百万点读写与在线扩缩容

在 OrbStack Linux 的持久卷上运行。每条命令独立创建三副本集群，计时固定为 300 秒。不要并发运行多轮或同时编译。临时数据默认放在 `$ZMBASE/reports` 所在卷，也可以通过 `--volume` 指定已有持久化目录。建议预留至少 50 GiB。报告保存在 `$ZMBASE/reports`，脚本退出会清理临时数据。报告中的 `filesystem` 标明实际文件系统。共享文件系统可能无法读取块设备计数，详见 `device_counters_available`。

```bash
make cluster-scale CLUSTER_SCALE_NAME=steady
make cluster-scale CLUSTER_SCALE_NAME=move CLUSTER_SCALE_ARGS=--move
make cluster-scale CLUSTER_SCALE_NAME=probes CLUSTER_SCALE_ARGS="--move --move-probes"
make cluster-scale CLUSTER_SCALE_NAME=midpoint CLUSTER_SCALE_ARGS="--move --move-probes --move-after 150"
make cluster-scale CLUSTER_SCALE_NAME=midpoint96 CLUSTER_SCALE_ARGS="--move --move-probes --move-after 150 --workers 96"
make cluster-scale CLUSTER_SCALE_NAME=headroom CLUSTER_SCALE_ARGS=--headroom
make cluster-scale CLUSTER_SCALE_NAME=headroom-move CLUSTER_SCALE_ARGS="--headroom --move --move-probes"
make cluster-scale CLUSTER_SCALE_NAME=batched CLUSTER_SCALE_ARGS="--headroom --move --move-probes --commit-batch-us 6000 --checkpoint-mib-per-sec 48"
# 在 OrbStack 挂载的工作区执行，报告中的 filesystem 应为 virtiofs
mkdir -p run
make cluster-scale CLUSTER_SCALE_NAME=shared CLUSTER_SCALE_ARGS="--headroom --move --move-probes --volume $(pwd)/run"
```

- 压测使用新建的 `indexed_log` 卷，8 个数据分片、默认 64 个并发发送任务、每存储节点 2,048 MiB 工作集软预算，提交合并窗口 4 ms，检查点与副本传输分别限速 80 和 48 MiB/s。向两个写入口每秒计划发出 500 批，每批 2,000 点，10 秒更新一遍 1,000 万时序。先注册全部时序，再为 50 个看板分组各预填 1,000 条时序的 405 个历史点。10 秒预热后，每 10 秒同时发出 50 个一小时范围查询，核对每个分组每一步的值。所有延迟从计划发起时间开始计，包含发送端排队。固定窗口在 Linux 使用内核定时器完成每批发送前最后 1.5 ms 的等待，仍在计划时刻后才解包标签和编码请求。窗口到期停止发出新请求。
- `--move` 默认在正式写入约 30 秒后启动 3→6→3 调整。`--move-after 150` 在服务端已插入相当于 150 秒正式负载的样本后再触发，实际时间受两秒采样间隔和写入积压影响。三台新增存储分别接收一个数据分片并接任主副本，再迁出和迁回目录，最后恢复三个数据分片的原配置。每个分片保持三副本。报告按计划时间统计迁移期间延迟，`.sender.json` 保留请求时间序列。迁移区间必须覆盖实际读和写请求。`during_moves.write.p99_ms` 从第一步开始至第八步结束独立计算，超过 100 ms 即判失败。`move_phases` 另列扩容（含目录迁出）、缩容（含目录迁回）和各步的 P99、最大值及请求量。请求按计划时刻落在左闭右开区间中，计入排队和跨过区间末尾的全部耗时。恢复原配置后立即停止三台新增存储，继续读写到正式窗口结束。
- `--move-probes` 在看板之外每 50 ms 发起一个即时查询，轮流走两个查询入口。每次核对 1,000 条时序按服务分组后的 10 个计数。探针覆盖所有成员变更步骤，并持续到退役节点停机之后。`move_probes` 单独报告每次计划发起时间、含排队的延迟、HTTP 状态、结果错误和 P99。该组检查不计入 1,500 次看板延迟分布。
- `--headroom` 将供给提高到 1,020 万时序、102 万点/秒，保持每条时序 10 秒一个点，另查 300 秒内实际确认速率和计入尾部耗时的速率是否都超过 100 万点/秒。
- `load.confirmed_in_window` 仅统计窗口内返回成功的样本，`trailing_acks` 为窗口结束后确认的样本，`load.unsent` 为截至窗口结束尚未发出的样本。只有全部发出并确认、全程和迁移期写入 P99 均 ≤100 ms、查询 P99 ≤2 秒、1,500 个查询正确且准时完成、无服务错误、60 秒内恢复和全部样本校验通过，才记录 `passed=true`。每轮先核对全部副本追平，再向三个存储同时发送 SIGKILL。重启后验证旧读和新写，最后按每组 1,000 条时序完整比对标签、时间戳和值。注册、预热、排空、恢复和全量核对耗时单列。若并发任务在截止时间前后乱序完成，审计按发送时间线重建已确认批次对应的时序和时间戳。时间线与确认量不符时拒绝认证，任何漏发仍判整轮失败。

`make cluster-scale` 还会对照发送端的逐请求时间序列，独立复算全程及迁移期延迟、尾部确认量和恢复计数。复核已有记录时，把同名 `.json` 和 `.sender.json` 放在一起，在 OrbStack 中执行 `python3 bench/cluster/check_scale.py 报告名.json`。该命令不启动服务，也不重跑写入。它只验证两份记录的一致性，逐点比对仍由原压测中的恢复审计完成。

测试边界和结果见[集群扩缩容与混合负载](cluster-scaling.md)与[0.2.0 集群验证记录](cluster-validation.md)。

## 依赖和验证

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
export PATH="$ZMBASE/bin:$CARGO_TARGET_DIR/release:$PATH"
make setup
make verify
make bench build
```

`scripts/tools.py` 校验 zerolang、Prometheus、VictoriaMetrics 和 Collector 的下载摘要，并固定 Prometheus 和合规语料的 Go 模块版本与校验和。Python SDK 安装到缓存目录下的隔离环境。Cargo、Go 和 Python 软件源需要可访问，已有完整缓存时可在离线环境使用。仅核对 0.3.0 功能时 `make cluster-setup` 已提供所需测试工具，无需下载比较数据库。构建大规模测试工具需要 `bench` 特性。混合协议工具和自定义 YAML 配置由系统 Python 读取，需要 PyYAML。最后执行普通 `build` 得到无故障注入功能的服务端。

| 命令 | 覆盖内容 |
| --- | --- |
| `make lint` | rustfmt、Clippy、gofmt、Go vet。Prometheus 迭代器必须实现特定的 Seek 签名，脚本只豁免该方法与 Go 标准 Seek 接口的签名冲突 |
| `make leaves` | ARM64 和 x86_64 的 zerolang 验证、lint 和打包，独立 C 程序比较非对齐输入、尾部和差异键，用不可访问页核对新增内核的访问边界 |
| `make linked` | 读取发行程序的 ELF 符号和只读可执行段，逐个比较 zerolang 验证后打包的字节，报告位于 `$ZMBASE/reports/linked.json` |
| `make unit` | 启用内核和纯 Rust 回退路径，覆盖存储、编码、查询和历史修正 |
| `make api` | 真实 Prometheus、OTLP SDK 和 Collector，过载、冲突、乱序、重试，强杀后在 zerolang 和 Rust 两种模式间交叉读取检查点及未封存 WAL |
| `make faults` | 单独启用故障注入，以 SIGKILL 检查 WAL、检查点、合并和汇总发布边界，另测写入长度受限 |
| `make compat` | 从参考源码导出查询语料，固定数据和求值时间，对照运行两套 HTTP 服务，再执行独立上游合规测试 |

[双架构内核说明](zerolang-x86_64-0.3.md)列出各内核的条件和回退行为。`make cluster-check` 使用启用调用计数的测试程序。`indexed.py` 检查索引日志展开、副本取值和追加内存记录。`windows.py` 在同一批输入上比较 Prometheus、集群下推、原始路径和关闭 zerolang 的结果。关闭内核后所有调用计数均应为零。通过加载器跨架构运行诊断程序时，可将测试进程的 `ZM_TEST_ARCH` 设为目标架构。它只控制 Python 对调用计数的预期，指令选择由服务进程检测 CPU。

`make leaves` 逐架构验证 30 个叶函数。C 测试用保护页检查读写范围，逐个替换压缩组的四个位置，检查符号位、全部指数、相邻逆序和整数判定。`tests/objects.py` 在同一实例的两个租户中构造单调与重置两类输入，核对计数器增量、重置次数和直方图总数及和。归档并清空缓存后，再用关闭 Zerolang 的读取路径核对。x86_64 缺少 SSSE3 时，预期字节重排相关的 8 个调用计数保持为零，其他内核仍可调用。

跨架构恢复可以在同一 OrbStack Linux 来宾中验证。将 `ZM_TEST_RESTART_BINARY` 设为另一架构同版本服务端的绝对路径，必要时用脚本调用该架构的动态加载器。`tests/cluster/indexed.py` 在强制终止三个投票副本后用目标程序恢复，保留原来的读写入口。`tests/cluster/rolling.py` 逐个替换存储节点、写入和查询入口，每次都写入一条带节点标签的样本并立即读取。交换起始和目标程序后重复即可覆盖两个方向。该变量只影响这两个测试用例。

0.3.0 使用全新格式和独立数据卷。恢复测试只在相同格式、相同租户目录下重启和重放。不要将旧版数据目录、凭据或备份作为本版本升级输入。

兼容性输出在 `$ZMBASE/reports/`。特性清单由固定版本的 Go 注册表生成。测试使用临时副本与 Go overlay，不修改上游源码或模块缓存。实测矩阵包含默认启用与须显式开启的语法、运算符、函数、范围和即时查询、HTTP 参数、错误和告警。数字字符串允许相对误差 1e-12、绝对误差 1e-15，区分正零与负零。无顺序要求的向量按完整标签集排序，耗时只比字段和有效性。

独立合规套件使用上游生成的两份相同回放。两个 Prometheus 实例分别抓取，接入适配器用 Remote Read 读取二者的 `demo_.*` 原始数据，按完整时序的 Protobuf 字节排序并逐项比较。核对一致后才将第二份数据通过 Remote Write 写入 ZeroMetrics，再对官方参考实例和 ZeroMetrics 直接发起上游查询。抓取间隔为 100 ms，只调整合成数据的传输节奏，上游的样本时间戳、表达式、查询区间与比较器保持不变。若输入不同，检查在准备阶段失败。ZeroMetrics 服务本身无需提供 Remote Read。

兼容性脚本同时执行 `sliding_windows` 检查。使用含重置和小数值的三条计数器序列，按一个或多个步长前移看板，逐项比对 14 个范围函数、6 种聚合及不应复用的时间修饰和组合表达式。最后向已查询区间补入一个点，再次比对同一窗口及其后继窗口。Rust 测试另检查组别变化和复用时的全查询内存上限。

`make api` 还运行 `tests/batch.py`。向官方 Prometheus 和三套 ZeroMetrics 写入同一批 Remote Write 样本。三套分别为默认执行、关闭 zerolang 和关闭批量查询，均关闭结果缓存。测试覆盖内存、检查点、非等间隔、特殊浮点值、补写和再次封存。单机和集群的窗口用例先执行上述对照，再逐点核对与 Prometheus 相同的时间戳和解析后的 binary64 位型，包含负零。三套本地服务在归一化时序顺序和计时后还要返回完全相同的字段和值字符串。用服务指标确认批量执行与回退均发生。直接复查时可用

```bash
python3 tests/batch.py --binary "$CARGO_TARGET_DIR/release/zerometrics" \
  --failure "$ZMBASE/reports/first-batch-difference.json"
```

## 打包与交叉编译

```bash
make package
bash tests/package.sh "out/zerometrics-0.3.0-linux-$(uname -m).tar.gz"
# ARM64 OrbStack 内已有 Rust x86_64 GNU 目标和 x86_64-linux-gnu-gcc 时
make cross-package TARGET=x86_64-unknown-linux-gnu
bash tests/package.sh out/zerometrics-0.3.0-linux-x86_64.tar.gz
```

`tests/package.sh` 解压到临时目录，校验包和内部文件，验证示例，使用包内可执行文件运行真实客户端、强杀恢复和重试。跨架构测试依赖 Linux 的二进制格式支持与目标动态加载器。模拟执行仅验证行为。原生性能需在相应架构复测。

## Grafana 联调

使用专用空卷和示例租户 101。先按[快速启动](../README.md#启动单机)生成演练密钥和读写凭据。测试会向新租户写入过去 24 小时的模拟数据，示例配置允许两天补写。

```bash
"$CARGO_TARGET_DIR/release/zerometrics" --config examples/grafana/standalone.yaml
```

在另一个 OrbStack Linux 终端运行以下命令，核对即时、范围、标签、元信息以及 GET、POST 的结果。

```bash
python3 tests/grafana.py --credentials-dir run/local/auth --tenant 101
export ZM_READ_TOKEN="$(cat run/local/auth/101.read.token)"
```

将 [数据源配置](../examples/grafana/datasource.yaml) 放到测试 Grafana 的 `provisioning/datasources` 下，在传入 `ZM_READ_TOKEN` 的环境中启动 Grafana，再导入[请求看板](../examples/grafana/requests.json)。数据源的回环地址要求 Grafana 和数据库位于同一网络命名空间。用 Chrome 打开看板，将实例切换为 `worker-05`，再将时间范围切换为最近 1 小时，确认两张图随之更新。演练令牌一小时过期，续签后重新加载数据源。不要把写入或平台权限交给看板。

## 单机查询对照

先完成前述构建，在 Linux 文件系统准备独立目录。都使用同一个 `zmbench` 和 30 秒对齐的时间基准。原始库只在准备时写一次，每次测试从独立副本启动。初始化、回读、计时和关停单独记录。请保持测试期间的其他负载稳定。

```bash
set -eu
work=$(mktemp -d "$ZMBASE/query.XXXXXXXX")
origin=$(( ($(date +%s) / 30 - 1) * 30000 ))
for engine in zm vm; do
  python3 bench/query.py "$engine" seed --base-ms "$origin" \
    --fixture "$work/$engine" --output "$work/input-seed-$engine"
  python3 bench/query.py "$engine" audit --fixture "$work/$engine" \
    --output "$work/input-audit-$engine"
done

run_query_trial() {
  engine=$1 profile=$2 round=$3
  python3 bench/query.py "$engine" "$profile" --seconds 300 \
    --fixture "$work/$engine" --output "$work/$round-$profile-$engine"
}
for profile in range high mixed dashboard; do
  run_query_trial vm "$profile" a
  run_query_trial zm "$profile" a
  run_query_trial zm "$profile" b
  run_query_trial vm "$profile" b
done
python3 bench/query_report.py "$work" --fixture input --out "$work/comparison.json"
```

一次 `bench/query.py` 只测一库、一个场景，默认计时 300 秒。用 `--profiles range` 等参数可以汇总已完成的成对场景。旧版 600 秒记录可单独回放，报告拒绝混合时长。预置和全量回读不计入吞吐。查询对照允许 48 小时补写以便各轮回放同一时间坐标，服务默认仍为 2 小时。保留源库和报告直至核对完成。

要复查各项优化的贡献，继续使用上一步的数据库副本来源和服务端二进制。分别关闭 zerolang 和批量求值，两种设置都保留 Prometheus 解析和类型检查。前者保留 Rust 的批量算法，后者将求值交给进程内的上游引擎。

```bash
controls=()
run_query_control() {
  name=$1 profile=$2 flag=$3
  target="$work/$name-$profile-zm"
  python3 bench/query.py zm "$profile" --seconds 300 --fixture "$work/zm" \
    --server-flag="$flag" --output "$target"
  controls+=(--control "$target")
}
run_query_control rust1 range --no-zerolang
run_query_control rust1 high --no-zerolang
run_query_control upstream range --no-batch-queries
run_query_control rust2 high --no-zerolang
run_query_control rust2 range --no-zerolang
python3 bench/query_report.py "$work" --fixture input "${controls[@]}" \
  --out "$work/comparison-with-controls.json"
```

计时构建不启用 `profile-kernels`。如需确认各内核的调用情况，可在测试之外单独构建并执行

```bash
cargo build --release --locked --features profile-kernels --bin zerometrics
python3 tests/batch.py --binary "$CARGO_TARGET_DIR/release/zerometrics"
make build
```

在 ARM64 上运行 `make bench` 后，使用 `"$CARGO_TARGET_DIR/release/zmleaves" --runs` 对照批量时间检查、Head 追加、WAL 和检查点收集、压缩列分类和直接聚合、事件定位及跨步补偿求和。工具在同一线程交替开关 zerolang，记录每组 8 对线程 CPU 时间和中位数。分段窗口项的 `rows` 表示每步点数，测试列约 1,950 点。结果用于决定适合分派的输入规模。数据库倍率另由完整负载、排队、正确性和恢复检查判定。

## 千万序列混合负载

```bash
mkdir -p "$ZMBASE/runs"
run="$ZMBASE/runs/mixed-$(date -u +%Y%m%dT%H%M%SZ)"
python3 bench/mixed.py --out "$run" --lead 100 --warm 30 --seconds 300 \
  --wal sync --crash --resume --audit --drain 600
python3 bench/report.py "$run" --output "$run/report.json" --require-pass
```

- 另选 `--wal async` 测恢复缺失。要更换磁盘卷，添加 `--volume /已有目录`，脚本只在其中创建独立临时数据目录。结果保存在 `--out`。需要进一步离线分析时加 `--keep`。共享卷复现时，在仓库根目录执行 `mkdir -p run`，给混合测试和两种数据库的对照命令都加上 `--volume "$PWD/run"`。
- 服务端 8 vCPU、16 GiB，发送端 4 vCPU、6 GiB，均禁用交换。它们共享物理机。记录 CPU、内存峰值、匿名内存、文件缓存、设备统计和主机负载。不要在正式对照时同时运行其他压力测试。
- 用 `zmfixture` 生成 10,000 个池，每池 1,000 条序列，每条预置 720 个 10 秒时间槽。按延迟计划扣留 764,000 个点，其他 7,199,236,000 个点通过实际编码器写入。预置、预热与故障前额外负载单独计数。`--lead` 须覆盖预置和首次启动时间。
- 每个 2,000 点的包包含两个延迟点。时序各自按 2、30 或 718 个时间槽补写。两种 Remote Write 各 40%，OTLP Cumulative 数值 10%、Delta 数值 9%、累计指数直方图 1%。直方图有 16 个非空桶。OTLP 在 HTTP 和 gRPC 之间分配，并覆盖 gzip 与未压缩形式。
- 每轮计时 5 分钟，预期写入 3 亿点。每 10 秒同时启动 50 个面板，每个读取一小时，步长 30 秒，对 1,000 条序列逐条计算 5 分钟 rate，再按 10 个服务汇总。每轮 1,500 条查询，逐项校验 181.5 万个数值及时间戳。超时、失败、查询错误和迟到调度不能跳过。数据预置、预热、强杀、重启、停止施压后的排空与核对分别计时。
- `--crash` 在计时后继续写入，积累接近轮转门槛的 WAL 并执行 SIGKILL。重新启动后检查迟到 Delta 及其后继点，再写入并读取探针。`--resume` 按原吞吐继续 20 秒。`--drain` 触发检查点并等待合并与汇总排空。
- `--audit` 用独立发送记录逐分区核对预置点与收到成功响应的样本。响应未决的批次单列。比较标签、时间、值位、附加时间与直方图。若确认数据有损失，报告受影响的批次数、部分丢失的批次数和首次、末次缺失确认的时间。时间以客户端收到响应的时刻为准。强杀模拟单进程故障，不能替代整机断电试验。

### 解读计时边界

确认日志按每批 2,000 点记录计划时刻和实际收到响应的时刻。固定时间窗包含起点，不包含终点。查看 `bench/report.py` 输出中的 `ledger`，可区分以下几项。

| 字段 | 计数方式 |
| --- | --- |
| `scheduled_ack_points` | 窗内计划发送，最终确认的唯一点数。用它除以包含尾部等待的实际时长，得到 `measured_ack_sps` |
| `wall_clock_points` | 在窗内收到确认的点数，包含跨入窗口的预热响应 |
| `warmup_carry_points` | 预热时安排、计时开始后才确认的点数 |
| `scheduled_after_stop_points` | 窗内安排、在终点或之后才确认的点数 |
| `scheduled_wall_clock_points` | 同时在窗内安排和确认的唯一点数。除以计时秒数，得到 `scheduled_wall_clock_sps` |
| `schedule_boundary_mismatches` | 按批次编号和按计划时刻判断是否属于计时窗，两者不一致的批次数。非零即判失败 |

另用 `--pools 10200` 按相同采样周期测试 1,020 万条时序、每秒 102 万点的负载。报告用 `mixed_profile` 区分标准轮次 `standard` 和余量轮次 `headroom`。后者要求时序数和供给速率都严格超过标准，使用同步 WAL，执行全部延迟、队列和恢复检查，还要求扣除预热响应后的窗内速率和计入尾部等待的速率都超过每秒 100 万点。两种轮次分开报告。

## VictoriaMetrics 对照

在相同存储卷上按顺序执行。下面的 200 万点每秒仅为一个档位。对两侧分别提高供给速率，并重复稳定档和相邻失败档。固定 1,000 万序列、每次 2,000 点、40 个发送线程、50 个面板与刷盘目标。查询负载使用双方共同支持的 Remote Write v1 浮点计数器，完整预置所查序列的 65 分钟以上历史。

```bash
trial="$ZMBASE/runs/shared-$(date -u +%Y%m%dT%H%M%SZ)"
for db in vm zm; do
  python3 bench/run.py "$db" --output "$trial-$db" --series 10000000 \
    --rate 2000000 --batch 2000 --workers 40 --panels 50 --warm 30 --seconds 300 \
    --wal async --load-flag=-full --load-flag=-dense --load-flag=-varied \
    --load-flag=-max-lag=90s --restart clean --settle 6 --drain 300 --audit all
done
python3 bench/report.py "$trial-vm" "$trial-zm" --output "$trial.json"
```

两种数据库都按同一速率生成数据。每个面板的 1,000 条序列按实际写入频率预置 4,050 秒数据。启用 `-varied` 时，同一服务的一对实例使用相反的确定性扰动，每条序列的增量都会变化。服务汇总仍有独立的精确预期值。每个请求的 10 条曲线、121 个时间戳和 1,210 个值都要校验。去掉 `-varied` 可另测线性计数器，结果分开统计。发送端的 `-max-lag` 是防止超载无限延长的中止条件，延迟判定仍从原计划时刻开始。

使用 `--wal default` 比较各自默认值。使用 `--wal async` 比较相同 1 秒刷盘目标，VM 同时设置 `-search.latencyOffset=0s`。两侧实现的同步边界不同。用 `--restart crash --settle 0` 取代正常停机与排空参数，单列异常恢复缺失。加 `--server-flag=--no-zerolang` 仅对 ZeroMetrics 做同二进制对照。

复现 0.1.0 的分项测试时，沿用上面的批次、并发、历史和数据卷，按表替换参数。每次使用新目录。

| 目的 | 数据库与写入速率 | 单轮与设置 |
| --- | --- | --- |
| 稳定档及相邻失败档 | VM 每秒 500 万和 560 万点，ZeroMetrics 每秒 1,220 万和 1,700 万点 | 各档 300 秒，两轮，第二轮反向 |
| 同速率与内核开关 | ZeroMetrics 每秒 500 万点 | 300 秒，依次开、关、关、开 |
| 各自默认配置 | 两侧每秒 200 万点 | 90 秒，`--wal default` |
| 未排空时强杀 | 两侧每秒 200 万点 | 60 秒，`--restart crash --settle 0 --drain 0`，两轮，第二轮反向 |
| 标签变化 | 两侧每秒 200 万点 | 90 秒，`--load-flag=-churn-every=500` |
| 容量变化 | ZeroMetrics 10 万、100 万、1,000 万条时序，`--rate` 为时序数除以 10 | 60 秒，`--wal sync` |

稳定档须完成计划写入、正确返回完整查询、写入 P99 ≤ 100 ms、查询 P99 ≤ 2 s、无发送端限制与持续积压、重启后按序列核对点数。固定面板调度提供的是已服务查询吞吐。调整 `--load-flag=-query-period=2s` 等参数可以另测更高刷新率，不能把不同调度混入同一比较。

`bench/report.py` 会保留不完整和失败结果。根据客机 CPU 统计和两个 cgroup 的用量估算其他任务的开销。它无法计量宿主机上的调度干扰。交错安排两侧测试，检查各时间段的队列、排空时长和复测结果。

`client_backlog.peak_complete_interval` 取完全位于计时窗口内的发送器日志区间，列出排队峰值最大的那一段及与其重合的 CPU 采样。时间均相对计时起点，采样的首尾可能略宽于日志区间。排除横跨预热或故障准备的日志区间后，该值可能低于全部请求的最大排队时间。这项诊断只用于定位波动，全部计时请求仍参与延迟和吞吐判定。

为每档每轮建立独立的输出目录。将同一组试验的完整目录作为参数传给 `python3 bench/compare.py --output "$ZMBASE/reports/comparison.json" 目录1 目录2 …`。默认每个判定档至少两次，每轮至少 300 秒。两侧都要有重复通过的稳定档与相邻的重复失败档。提前中止、核对错误、缺少证据的轮次不能用作稳定上限。报告列出 ZeroMetrics 稳定档较低实测值除以 VM 稳定档较高实测值的比率。只有用 VM 相邻失败档的供给速率作分母依然严格大于 2.0，脚本才会判定达到倍率目标。

## 单项分析

**实际调用统计。** 用 `cargo build --locked --release --bin zerometrics --features profile-kernels` 生成独立诊断版本。访问 `/metrics` 查看 `zerometrics_zerolang_calls_total{kernel="..."}`，每个分块调用单独计数。该版本有额外的原子计数开销。正式吞吐对照与发行包均不启用此特性。

**时序变化。** 上述配置加 `--load-flag=-churn-every=500`，在不影响看板的前提下，每轮第 500、1,000 等批次改用新的 `generation` 标签。每轮 5,000 批中新增 20,000 条时序。原始登记样本仍可查。重启核对包括所有新增标签组。该场景单独报告，倍率计算拒绝混入变更过标签的轮次。

**zerolang 整机开关。** 固定同一份服务和发送器、同一速率及所有其余参数，顺序执行开启、关闭、关闭、开启四轮。每轮使用新的数据目录。使用 `python3 bench/compare.py --switch --seconds 300 --output "$ZMBASE/reports/switch.json" 目录1 目录2 目录3 目录4` 对照每百万点消耗的服务端 CPU 秒、写入与查询 P99。未通过正确性或稳定性检查的配对会标为不完整。

使用 `zmleaves > "$ZMBASE/reports/leaves.jsonl"` 交替测试同进程的 Rust 与 zerolang 路径。每个尺寸各测 8 次，以线程 CPU 时间的中位数比较。`bench/walbench.py` 使用临时文件诊断不同卷的同步等待。`bench/device.py` 可以被动记录共享块设备，随后用 `bench/stalls.py` 与确认记录按时间对齐。共享设备统计包含其他任务，时间重合只用于定位。

运行 `python3 bench/stalls.py "$run"`，可以分别查看发起编码前已等待超过 100 ms 的请求数、从编码到收到响应超过 100 ms 的请求数，以及两段各自未超限、合计超限的请求数。从编码到收到响应包括客户端编码、压缩、传输和数据库处理。看板区间从计划发起时间算到最慢的响应返回，重叠区间合并。用普通请求的重叠比例对照慢请求，不能据此认定查询导致写入变慢。

两卷同时写入可以观察停顿是否发生在相同时间段。每卷的默认速率约为 23.8 MB/s，每 8 ms 追加 190,464 字节后执行 `fdatasync`，对应早期逐点 WAL 的负载。两卷增加的总负载须单列。不要在整机计时或恢复核对期间运行这个探针。

```bash
mkdir -p run
python3 bench/walbench.py "$ZMBASE" "$PWD/run" --paired --methods append \
  --rounds 2 --seconds 60 --output "$ZMBASE/reports/volumes.jsonl"
```

## 保存与复查证据

### 0.1.1 查询、写入与恢复

在源码目录运行以下命令。若源码和证据是分别解压的，设置 `packages` 为包含压缩包和版本校验清单的目录。下面的核对只读记录，无需重建千万条时序或再次施压。

```bash
set -eu
packages=${packages:-out}
(cd "$packages" && sha256sum --check zerometrics-0.1.1-SHA256SUMS)
dest=$(mktemp -d)
tar xzf "$packages/zerometrics-0.1.1-evidence.tar.gz" -C "$dest"
(cd "$dest/evidence" && sha256sum --check --quiet SHA256SUMS)
r="$dest/evidence/runs"
python3 bench/query_report.py "$r" --fixture s4 --rounds e f \
  --control "$r/rust1-range-zm" --control "$r/rust1-high-zm" \
  --control "$r/upstream-range-zm" --control "$r/rust2-high-zm" \
  --control "$r/rust2-range-zm" --out "$dest/comparison.json"
cmp "$dest/comparison.json" "$dest/evidence/comparison.json"
python3 bench/report.py "$r/sync" --require-pass --output "$dest/sync.json"
cmp "$dest/sync.json" "$r/sync/report.json"
```

`runs` 保存验收数据、查询请求和响应的统计、资源采样、重启核对与同步 WAL 确认记录。`checks` 包含兼容性、内核和发行包验证记录。`additional` 保留较早的候选版本、预检与未完整运行的诊断。要核对较早候选的看板失败，可单独执行以下命令，预期退出码为 1，且重算结果与归档一致。

```bash
extra="$dest/evidence/additional"
rc=0
python3 bench/query_report.py "$extra" --fixture s3 --rounds c d \
  --out "$dest/before.json" || rc=$?
test "$rc" -eq 1
cmp "$dest/before.json" "$extra/before.json"
```

### 0.1.0 写入档位

使用 `python3 bench/archive.py --output out/zerometrics-evidence.tar.gz 轮次目录1 轮次目录2` 打包指定压测记录，可追加多个 `--include 检查日志`。工具按固定的文件清单收集配置、原始负载报告、采样、确认记录与重启核对结果，跳过数据库文件。文本中的本地路径前缀会替换为变量。归档前会用复制后的文件重新计算结果。请在仓库根目录的 Bash 终端按下列方式复查。

```bash
(cd out && sha256sum --check zerometrics-evidence.tar.gz.sha256)
dest=$(mktemp -d)
tar xzf out/zerometrics-evidence.tar.gz -C "$dest"
(cd "$dest/evidence" && sha256sum --check --quiet SHA256SUMS)
r="$dest/evidence/runs"
python3 bench/report.py "$r"/*
python3 bench/compare.py --output "$dest/compare16.json" \
  "$r"/band13a-vm-2000000 "$r"/band13b-vm-2600000 "$r"/band14a-vm-3400000 \
  "$r"/band15*-vm-* "$r"/band16*
cmp "$dest/compare16.json" "$dest/evidence/checks/compare16.json"
python3 bench/compare.py --switch --seconds 300 --output "$dest/switch16.json" \
  "$r"/{on16a,off16a,off16b,on16b}-zm-5000000
cmp "$dest/switch16.json" "$dest/evidence/checks/switch16.json"
python3 bench/report.py --require-pass \
  "$r"/mixed-10m16-{sync,async} "$r"/margin16r-sync
```

倍率对照各轮使用相同的客户端和 VM 二进制。开关复测使用单个 ZeroMetrics 二进制，按开启、关闭、关闭、开启的顺序运行，反向配对以观察顺序影响。每轮独立初始化。早期构建的 ZeroMetrics、预试、默认刷盘设置和不同长度的试验仍保存在包内，未混入构建 16 的倍率。复查可以从原始观测重算判定，逐点核验数据库内容则需要重新生成数据并运行负载。
