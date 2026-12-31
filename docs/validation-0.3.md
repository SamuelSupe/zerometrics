# ZeroMetrics 0.3.0 功能验收

> 历史材料，保留原版本的设计、操作或验证条件。当前版本请查阅 [0.4 集群架构](cluster-design.md)、[运维手册](cluster.md)和[验证说明](testing.md)。

目标是验证[原生多租户与冷热分层方案第 13.2 节](multi-tenant-object-storage.md#132-正确性验收)。单机和集群均从空卷启动。所有服务、构建、故障注入、测试客户端和容器在本地 OrbStack Linux 内运行。Chrome 仅用于查看 Grafana。

## 如何复测

准备 Rust、Go、Python 3.11+ 和 venv、OpenSSL、curl、GNU Make、`protoc`、两种目标的 GCC、交叉运行支持和 Docker。测过的环境为 Linux aarch64、Rust 1.100.1、Go 1.27.5、zerolang 0.18.2、protoc 3.21.12。设置 `ZMBASE` 可将依赖缓存和报告放在另一个独立目录。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
export PATH="$ZMBASE/bin:$CARGO_TARGET_DIR/release:$PATH"
make cluster-setup
export ZM_MINIO_IMAGE=bitnamilegacy/minio:2025.7.23
sudo docker image inspect "$ZM_MINIO_IMAGE" >/dev/null || sudo docker pull "$ZM_MINIO_IMAGE"
make verify-03 ZM_INDEXED_LOG=1
make cluster-check ZM_INDEXED_LOG=0
```

`cluster-setup` 也包含单机验收工具。`verify-03` 依次执行 `verify`、`cluster-check`、`cluster-compat`、`tenancy-check`、`object-check`、`tenant-faults`、`minio-check`。这些目标会生成本地短期凭据，使用独立临时数据卷。共享语料和部分固定端口，分项复测请按顺序进行。集群租户用例单独指定索引日志，通用集群用例另跑默认布局。

MinIO 用例只操作脚本启动的临时容器和测试桶。镜像需含 `minio`、`mc` 和 `sh`。非 root 用户需能在虚拟机内使用 `sudo -n` 调用 Docker，并为临时容器传递两项 MinIO 环境变量。停顿测试使用 Docker 的 `pause` 和 `unpause`。物理删除测试需要列举和清理测试桶的版本，集群快照用例会实际等待保留期结束。

## 功能证据

本节保留 0.3.0 初次功能验收的测试数量和发行程序信息。后续扩展的叶函数、双架构字节比对和最新兼容验证见[双架构内核说明](zerolang-x86_64-0.3.md)。

| 检查 | 场景与判定 |
| --- | --- |
| 构建与内核 | rustfmt、Clippy、gofmt、Go vet。两个目标共 30 个 zerolang 叶函数通过验证、lint 与 C 对照。原生内核构建 79 项 Rust 单测，纯 Rust 回退构建 78 项。Go 三个测试包、Python 17 项工具测试。 |
| 租户边界 | 在同一分片复用局部 ID、标签和时间戳，核对 Remote Write v1/v2、OTLP HTTP/gRPC、Delta 与累计数据、标签、元信息、重试、重启和换主。缺失、重复、无效编号、过期授权、错误权限及非受信网关均被拒绝。 |
| 读票据与取消 | 迟到的关闭请求不能关闭复用编号的新查询。暂停真实 MinIO，两条查询共享在途请求，首条断开后另一条能读完，回源次数与单条相同。最后一条取消释放 I/O 名额。冻结使旧读取失败，重新激活立即可用，邻居持续读写。 |
| 本地、混合和纯冷数据 | 显式派生指标逐窗核对分组、计数器重置、首末样本与时间、原生直方图。清缓存后按标签和时间核对 131 个浮点值的位型，含负零、非正规数与无穷值。ARM64 的 `keydiff` 在该次冷读实际调用 131 次，关闭 zerolang 后为 0 次。小块夹具中原生合并、Rust 合并、逐块读分别发出 2、2、23 次请求。该数字只反映这份夹具的范围合并。 |
| 故障与回收 | 上传、验证、发布、淘汰、重写和删除前后各一次强杀。另测服务不可达、额度不足、错误凭据、缺失对象、截断、索引及数据块损坏。需要损坏块且没有可用副本时返回 503。有效本地来源可供修复。 |
| 集群与迁移 | 通用集群脚本 20 个场景，含 64 分片、丢失多数派、网络分区、慢节点、3→6→3、检查点、迁移中断和重启。冷存储另测新主、清空 SSD 缓存、新投票节点、上游读取计费、异地前缀重建和备份全量校验。 |
| 删除与独立恢复 | 源导出和目标恢复分别鉴权。复制到新租户和新绑定，核对历史、元信息、Delta 续写和邻居数据。恢复中断时目标保持不可见，可用同一备份恢复进度。合规保留、S3 历史版本、独立备份、共享日志和旧快照分别阻止过早宣布物理清除。 |
| 配额与公平性 | 双写入口和双查询入口共同消费租户额度，换主和重启后核对已消费量、拒绝理由、队列与并发预留。一方持续超额写入和冷读时，另一方完成 20 组读写核对。 |

原生路径仅对符合类型、长度和架构条件的输入使用 zerolang。ARM64 支持的叶函数多于 x86_64。`--no-zerolang` 关闭原生内核，`--no-batch-queries` 关闭批量求值，`node_resources.archive_range_kib: 0` 关闭相邻冷块合读。开关不改变对象格式。

## PromQL 兼容性

参考服务为 Prometheus 3.17.0。对照上游语料、补充特性矩阵与上游合规套件，保留预期错误。即时和范围结果检查 HTTP 状态、标签、时间、数值、接口结构、告警及有序表达式的顺序。屏蔽机器耗时差异。跨引擎数值字符串比较容许相对误差 `1e-12` 和绝对误差 `1e-15`，区分零的符号。三种本地执行路径另做完全相同的输出核对。

| 检查 | 单机 | 集群 |
| --- | --- | --- |
| 3.17.0 差分 | 2,559 个结果一致，418 个错误一致 | 2,559 个结果一致，418 个错误一致 |
| 上游合规 | 660 项 | 下推、原始回传、Rust 回退各 660 项 |
| 额外查询矩阵 | 567 项，原生、Rust 与关闭批量查询对照 | 567 项，下推、原始回传与 Rust 对照 |

每套合规日志另含一次 `_setup`。单机报告见 `$ZMBASE/reports/{diff.jsonl,compliance.log}`，集群报告见 `$ZMBASE/reports/cluster/` 下的 `diff.jsonl` 与三个 `compliance-*.log`。差分和合规结果只覆盖被测语料，不能推出所有未来表达式都不会出现差异。

## 补充检查与边界

- Grafana 13.4.1 使用独立读凭据。三组服务的 24 小时模拟数据各返回 1,441 个分钟网格点。Chrome 实测了默认看板、实例筛选与时间范围切换。
- 短时混合协议验证使用 20 万条时序，预置 143,984,720 个样本，再确认写入 200,000 个样本。离线逐点核对无缺失、额外点或部分确认。这是功能检查。未进行 VM 性能比较，未将固定轮次时长、百万吞吐或迁移期 P99 作为放行条件。
- 对象后端实测 OpenDAL FS 和 S3 兼容的 MinIO。公网云服务、云 IAM/KMS、生产共享卷和跨机房网络需按部署环境另行核验。三副本采用 Raft 持久化多数派提交。备份恢复条件见[运维手册](tenancy.md#独立备份与恢复)。
- 普通 PromQL 不自动换用粗粒度汇总。跨分片保存可合并贡献，按稳定顺序汇合。跨租户查询、跨片全局终值替换和自动精度选择均未开放。

## 发行包检查

```bash
make package cross-package
for arch in aarch64 x86_64; do
  bash tests/package.sh "out/zerometrics-0.3.0-linux-$arch.tar.gz"
done
```

以上命令以 ARM64 为构建机。`tests/package.sh` 在独立目录校验压缩包、内层文件清单和二进制摘要，验证单机、分级、Grafana、对象存储和两种集群配置，并对解包后的程序执行真实客户端、PromQL、强杀恢复和 OTLP 检查。x86_64 通过虚拟机的跨架构运行能力验证行为。
