# ZeroMetrics 0.8.2 构建与验证

所有构建、运行、测试和演练均在本地 OrbStack Linux 内执行。示例中的 `ZMBASE` 与 `CARGO_TARGET_DIR` 应位于 Linux 本地盘，避免把大量编译文件写回挂载目录。使用同一套路径进行构建和验证。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
export PATH="$ZMBASE/bin:$CARGO_TARGET_DIR/release:$PATH"
make cluster-setup
make verify-05
```

基础环境需要 Rust、Go、GNU C、Make、curl、Python 3.11+、OpenSSL、flock、protoc、GNU binutils、相应的 Linux 交叉编译器和目标执行支持。`scripts/tools.py` 准备固定版本的 Zerolang、Prometheus、OTLP Collector、SDK 和测试语料。依赖已缓存时可设置 `CARGO_NET_OFFLINE=true`。`verify-05` 不运行吞吐压测和性能对比。检查失败先保留日志，按下面目标独立复验。

## 验收目标

| 命令 | 检查范围 |
| --- | --- |
| `make lint` | 格式（`cargo fmt`）、带告警门禁的 Clippy（`bench,fault-injection,profile-kernels`）、gofmt 和 `bench/` Go vet |
| `make unit` | 全工作区 Rust 单元测试（`a1990e7` **557 项默认 / 555 项 `--no-default-features`** 库测试，含 `zm-core` 73×2 0-ULP 内核对等与 `dense_welford_finite_matches_scalar_bit_for_bit`、`zm-agent` 93 项 SIMD 解析与透传对等、`Blocks` 单飞压测、`eval_fused_morsel_topk`、`decode_pool_threads`、存储恢复、编码、租户、`zm-promql` 求值与 HTTP v1 接口）及 Go 与 Python 工具 |
| `make zeroagent` | 发行构建 `zeroagent` 并执行 `--check-config --config packaging/systemd/zeroagent.yaml` 配置校验 |
| `make test-zeroagent` | 独立运行 `cargo test --locked -p zm-agent --lib`（93 项测试：覆盖 Zerolang SIMD 解析器、6 种 SD 与零 `STALE_NAN` 热重载、Pull/Push 协议、`FlatBatch`、RW v1/v2 透传对等与微批合并、15 种 Relabel、32 分片流式聚合 + SplitMix64 蓄水池 RNG、去重、100 租户有界内存、1→4 共享扇出、`ZMSPOOL1` 与 RW v2+Zstd 降级） |
| `make leaves` | ARM64、x86_64 各 **73 个**（共 **146 个**）Zerolang 内核，逐一验证、lint 和打包。**12×2 = 24** 个独立 C 保护页宿主程序（`leaves.c`、`runs.c`、`replicas.c`、`leaves_v6.c`、`leaves_v7_promql.c`、`leaves_v7_codec.c`、`leaves_v7_index.c` 以及 5 套 v0.8.2 套件：`leaves_v8_miniblock.c`、`leaves_v8_agent.c`、`leaves_v8_scaled_dod.c`、`leaves_v8_promql_dense.c`、`leaves_v8_hist_combine.c`）用保护页、非对齐数据、边界值与标量/0-ULP 结果检查双架构 ABI |
| `make linked` | 解析发行 ELF 的只读可执行段，逐字节核对全部 **73/73** 验证后的内核，生成 `$ZMBASE/reports/linked.json` |
| `make api faults` | 单机 Prometheus、SDK、Collector、列压缩、批量求值、崩溃恢复、写入短缺和故障注入 |
| `make compat` | 单机 Prometheus 3.17.0 2,977 项官方差分语料（`compare.py`）、660 项上游合规 0 跳过（`compliance.sh`）与 681 项实时差分（`differential.py`，覆盖上游解析器语料、深度嵌套 DoS 防护、核心求值与 Start Timestamps） |
| `make cluster-check` | 独立引导、协议、签名投票与恢复、四种确认模式、隔离与多代追赶、动态替补、持续读写扩缩容、检查点、修复、备份与分层 |
| `make cluster-compat` | 三个独立工作进程遍历 Prometheus 3.17.0 测试语料，随后分别用原生下推、原始扫描和 Rust 回退执行上游合规测试 |
| `make cluster-compat-async` | 分组日志、索引日志和异步入口下重复完整差分与三条合规路径，待三份应用完成后读回样本 |
| `make cluster-compat-handoff` | 四个参与放置的存储中一台全程离线。使用 `all`，实测替补写入，复跑完整差分与三条合规路径 |
| `make tenancy-check` | 多租户、mTLS、授权版本、静态份额、冷读计量、慢查与取消、双采集端、Remote Read |
| `make object-check tenant-faults` | OpenDAL FS、冷查询、本地淘汰、对象损坏与修复、备份、清理和恢复中断 |
| `make minio-check` | 本机临时 MinIO 服务，验证 S3 兼容路径、范围读、拷贝、缓存、版本清理和恢复。在 MinIO 暂停时验证下载合并、取消和租户冻结。需要 OrbStack Linux 内可以使用 Docker，缺省镜像为 `bitnamilegacy/minio:2025.7.23` |
| `make migration-check upgrade-check` | 样本分窗导入导出、v6 原生备份重放置、`>= v0.7.0` 兼容构建间的滚动替换和回退 |

`make verify` 覆盖基础门禁与单机。`make verify-05` 顺序执行全部 18 项门禁。测试占用临时目录、回环端口和测试用 Docker 容器。`cluster-test` 构建启用故障注入和内核计数，仅用于验证。发布构建须重新执行 `make build` 并核对 ELF。

禁用 Zerolang 原生叶内核（`--no-default-features`）的纯 Rust 回退路径须单独核验与默认构建的等价性：

```bash
cargo clippy --workspace --locked --all-targets --no-default-features --features bench,fault-injection -- -D warnings
cargo test --workspace --locked --lib --no-default-features --features bench
cargo build --locked --bins --no-default-features
```

## v0.8.2 Zerolang SIMD 扩展（73×2 叶内核）与发布门禁

除上述核心套件外，v0.8.2（`a1990e7`）强制执行 73×2 双架构叶内核、永久黄金升级兼容、并发压测、跨种子属性模糊、Operator 与 Helm 门禁（详见 [AGENTS.md](../AGENTS.md)）：

| v0.8.2 验收门禁（`a1990e7`） | 覆盖范围 | OrbStack Linux 实测结果 |
| --- | --- | --- |
| **`tests/leaves.sh`（`make leaves`）** | **73×2 = 146** 个静态验证/lint/打包叶内核 + **12×2 = 24** 套保护页 C 套件（含 5 套 `leaves_v8_{miniblock,agent,scaled_dod,promql_dense,hist_combine}.c`） | **146/146 叶内核 + 24/24 C 套件 PASS** |
| **静态检查与 `x86_64` 交叉验证** | `cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo check --locked --workspace --target x86_64-unknown-linux-gnu` | **ALL PASS（0 告警，73 个 x86_64 叶内核全量链接）** |
| **默认与纯 Rust 无内核库测试** | `cargo test --locked --workspace --lib --features bench` 与 `--no-default-features --workspace --lib` | **557/557 默认 & 555/555 无内核 PASS** |
| **黄金升级兼容与跨种子 0-ULP 属性测试** | `upgrade_compat`（`MINI→MIN2`）+ `ZM_PROP_SEED=1..2`（`zm-core prop`）+ `ZM_PROP_CASES=2000` 双架构 0-ULP | **`upgrade_compat` 2/2 PASS · 30/30 + 2,000 用例 0-ULP PASS** |

```bash
# 0. 73x2 = 146 双架构 Zerolang 叶内核 + 12x2 = 24 套保护页 C 套件验证
bash tests/leaves.sh
cargo check --locked --workspace --target x86_64-unknown-linux-gnu

# 1. 永久 >= v0.7.0 磁盘格式黄金二进制升级测试（MINI -> MIN2 双读、压实升级、重启 0 丢失）
cargo test --locked -p zm-storage --lib upgrade_compat

# 2. Blocks 单飞跨波次 AB-BA 与 Rayon 多波次压力测试（327 页 × 10 轮冷读，双引擎 io_uring / posix）
ZM_IO_ENGINE=uring cargo test --locked -p zm-storage --lib blocks_singleflight_rayon_multiwave_stress
ZM_IO_ENGINE=posix cargo test --locked -p zm-storage --lib blocks_singleflight_rayon_multiwave_stress

# 3. 自适应波次 topk 紧内存测试与 decode_pool 多核扩展测试（050e27c）
cargo test --locked -p zm-promql --lib eval_fused_morsel_topk
cargo test --locked -p zm-storage --lib decode_pool_threads

# 4. 确定性跨种子 0-ULP 属性与红队畸形输入模糊压测（支持 ZM_PROP_CASES=2000 高强度压测）
for seed in 1 2; do
  ZM_PROP_SEED="$seed" cargo test --locked -p zm-core --lib prop
done
ZM_PROP_SEED=1 ZM_PROP_CASES=2000 cargo test --locked -p zm-core --lib prop

# 5. ZeroAgent 0.8.2 独立构建与回归测试（含 Zerolang SIMD 解析、RW 透传对等、SplitMix64 RNG、20k 零 STALE_NAN 重载）
make zeroagent
make test-zeroagent

# 6. 纯 Go Kubernetes Operator 静态检查、竞态检测（36 项 / 86 用例）与构建
(cd deploy/operator && test -z "$(gofmt -l .)" && go vet ./... && go test -count=1 -v -race ./... && go build ./cmd/zm-operator)

# 7. Helm v3 Charts 语法与模板校验（ZeroMetrics + ZeroAgent）
helm lint deploy/helm/zerometrics
helm lint deploy/helm/zeroagent
helm template zeroagent deploy/helm/zeroagent > /dev/null
```

## 三项可用性回归

```bash
make tenant-bin
testbin="$CARGO_TARGET_DIR/cluster-test/zerometrics"
py="$ZMBASE/py/bin/python"
"$py" tests/cluster/publication.py --binary "$testbin"
"$py" tests/cluster/availability.py --binary "$testbin"
"$py" tests/cluster/handoff.py --binary "$testbin"
"$py" tests/cluster/defaults.py --binary "$testbin"
"$py" tests/cluster/placement.py --binary "$testbin"
for mode in all quorum fast async; do
    "$py" tests/cluster/generations.py --mode "$mode" --binary "$testbin"
    "$py" tests/cluster/availability.py --only online --mode "$mode" --binary "$testbin"
done
```

1. **离线成员隔离**。验证缺少多数时拒绝签发、活成员拒绝时停止、发布者中断和恢复、投票后失联、旧配置不能读写或执行纯标量查询。在存储多数尚未重启时恢复未完成的回执，检查等待期间签名文件不变。另将存活卷全部暂停在打开前超过 4 秒，恢复后只允许隔离真正离线的一台。检查暂停进程恢复后过期帧不能让其重新就绪，凭已完成回执追赶后再验证业务。过期的中间回执只允许推进管理状态，必须到达有效的最新代次且重新取得见证后才可服务。
2. **在线扩缩容**。在存储已接受两代路由、旧查询持有读视图、新查询入口已切换但写入仍按旧代双写等边界，暂停或强杀管理进程。沿用同一端口和 PID 发起真实请求，逐次核对累计值与固定查询结果。历史覆盖不足时必须留在双写态。默认 16,384 槽测试另外核对空槽证明。
3. **动态替补**。在第四台存储的同步提交之前暂停，断言原写入仍未确认。随后验证两个入口观察到不同失效节点、所有进程重启、Delta、原生直方图和指标元数据。模拟两台原生节点同时失效、区域约束与单候选计票。回填后有新写入必须重新等待，重复的同值元数据不能阻止回收。

## PromQL 正确性

```bash
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```

`$ZMBASE/reports/cluster`、`cluster-async` 和 `cluster-handoff` 分别保存同步多数、异步、单机故障下三份同步的结果。每组包含 Prometheus 3.17.0 测试语料及补充函数、窗口和特性用例。必须得到 2,559 次结果一致和 418 次预期错误一致，任何额外分类都应调查。每个合规运行首先比对实际抓取输入，再检查 660 个查询和 0 跳过。`make compat` 还会执行 `tests/compat/differential.py`，对照实时运行的 Prometheus 3.17.0 进程完成 681 项实时差分（含上游解析器测试集、深度嵌套防栈溢出探测、严格浮点字符串比对、原生直方图以及 `--enable-feature=st-storage` + `X-Prometheus-Use-Start-Timestamps: true` Start Timestamps 校验），要求 0 失败。只看到进程退出成功不能判定语料完整。

`verify-05` 最后用 `tests/compat/inputs.go` 对照单机和三组集群导出的语料。独立导出会打乱时序排列及符号表编号。比较前只对齐这两项，保留每条时序的写入顺序、浮点位与直方图内容。

存在差异时保留 `worker-*.log`、`results-*.jsonl`、`diff.jsonl` 和 `compliance-*.log`，先核对两边的时间戳、值、标签和输入完整性，再定位执行路径。异步写入要确认后台应用数、失败数和三份刷盘进度。备用场景检查 `handoffs` 及合规日志中的替补提交计数。

## 其他定向检查

```bash
ZM_GROUPED_LOG=1 ZM_INDEXED_LOG=1 "$py" tests/cluster/checkpoint.py --binary "$testbin"
"$py" tests/cluster/ledger.py --binary "$testbin"
"$py" tests/cluster/read_quorum.py --binary "$testbin"
"$py" tests/cluster/rollup_repair.py --binary "$testbin"
"$py" tests/cluster/disaster.py --binary "$testbin"
"$py" tests/governance.py --binary "$testbin"
"$py" tests/raw_archive.py --binary "$testbin" --minio
```

`tests/cluster/tiers.py` 在迟到修正前确认所有物理副本已发布测试输入，等待原始保留期结束后再核实汇总和拒写。

`tests/cluster/rollup_repair.py` 在第二次过期提交前强杀一台存储，观察三份副本的原始样本计数分别为 0、0、2。随后比较修复前后的 Delta 和原生直方图，在独立的新集群上恢复修复前的备份并续写。`tests/restore_recovery.py` 暂停一台存储的检查点，确认另外两台已经装入数据，新租户依旧不能对外服务，最后检查 WAL 后缀恢复。

`tests/cluster/windows.py` 比较 Prometheus、分布式下推、禁止下推和 Rust 回退的结果。每种写入模式的差分报告要求 2,977 条完整记录，预期 2,559 条成功结果和 418 条等价错误。要同时核验时间戳、浮点位、直方图和错误类别。测试中的暂时性存储错误不得作为匹配成功。上游合规套件有时会跳过不支持的查询。每条路径必须完成一次数据准备和 660 个查询用例，跳过任何一项均判定失败。

## 打包与交叉编译

```bash
make package
bash tests/package.sh "out/zerometrics-0.8.2-linux-$(uname -m).tar.gz"
make cross-package TARGET=x86_64-unknown-linux-gnu
python3 tests/linked.py "$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release/zerometrics" > "$ZMBASE/reports/linked-x86_64.json"
bash tests/package.sh out/zerometrics-0.8.2-linux-x86_64.tar.gz
```

交叉构建需要目标 Rust 标准库、GNU C 交叉工具链和 libc。ARM64 OrbStack 中执行 x86_64 测试时依赖转译和目标动态加载器。这能验证行为和 ABI，无法代表原生 x86_64 性能。包校验覆盖两个可执行文件、依赖声明、角色配置和引导脚本。发行归档只包含发行构建。使用 [README](../README.zh-CN.md) 的 `--smoke` 演练验证包内启动和重启。

在 ARM64 OrbStack 中，还可以把两种架构的发行程序放进同一个集群。该用例轮流停止三台存储并重复提交，两个查询入口分别核对普通样本、`increase()`、Delta、原生直方图与元数据。修复并生成检查点后，强杀所有进程，让各角色改用另一架构的程序打开原卷，再核对查询、修复清单和存储出站 RPC 计数。

`mixed_membership.py` 在同样的混合集群中强杀一台存储，保持两个租户读写，同时把放置节点数从 4 调到 5 再调回 4，并切换范围数。它会检查隔离回执、原配置拒绝就绪、逐代追赶、修复及架构互换后的查询。另一组独立数据卷用 OpenDAL 文件后端验证冷数据替补提升和互换后的读回。

```bash
for indexed in 0 1; do
  for test in mixed_release mixed_membership; do
    ZM_INDEXED_LOG="$indexed" ZM_GROUPED_LOG="$indexed" \
      "$ZMBASE/py/bin/python" "tests/cluster/$test.py" \
      --arm "$CARGO_TARGET_DIR/release/zerometrics" \
      --x86 "$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release/zerometrics"
  done
done
```

## 保存与复查证据

记录构建版本、程序摘要、目标架构、原生或转译运行方式、使用的配置、通过和失败的测试以及修复后复验结果。保留原始报告时排除测试凭据和私钥。历史 v0.7 61×2 内核性能门控评估与三路端到端对比见[Zerolang 优化与性能对比报告 (PDF)](zerolang-optimization-report.pdf)，v0.8.2 73×2 SIMD 扩展、全栈基准对比与完整工程验证记录见[ZeroMetrics + ZeroAgent 0.8.2 全栈对比与验证摘要](vs-victoriametrics.md)。
