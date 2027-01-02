# ZeroMetrics 0.8.2 数据导入、导出与恢复

ZeroMetrics `>= v0.7.0` 单机与 v6 集群支持永久原地存储升级兼容（`MINI`/`MIN2` 双读与后台压实无感升级，详见[升级兼容性](upgrade.md)与 [AGENTS.md](../AGENTS.md)）。若需从 0.5 及更早旧版本迁移，或进行跨集群/跨系统的历史样本迁移与灾备重放置，请在新身份与空卷上使用下方数据通道，并保留旧系统及原始数据直至独立核验完成。

| 目标 | 数据路径 | 适用范围 |
| --- | --- | --- |
| v6 集群灾备与重新放置 | [整集群备份与恢复](cluster.md#整集群备份与恢复) | 使用 `zm-backup`，相同虚拟槽数和完整租户集合，独立核验 SHA-256 与恢复来源 |
| 单机租户的独立副本 | [单机备份与恢复](tenancy.md#独立备份与恢复) | 单机管理 API，要求目标 ID 未使用且策略兼容 |
| 跨系统迁移可查询样本 | `zmmigrate` 通过 Remote Read 和 Remote Write v2 分窗传输 | 不保留原始 Delta 事件或租户策略，不能用作完整原生备份 |

集群恢复后应核对各租户的典型原始样本、累计边界、直方图、指标描述和冷层数据。在重放备份切点之后的写入前，确认源端有可用的事件记录，目标补写窗口覆盖所需时间。

## 大规模历史迁移

发行包已包含 `zmmigrate`。从源码构建时在 OrbStack Linux 内执行

```bash
mkdir -p "$HOME/.local/bin"
(cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$HOME/.local/bin/zmmigrate" ./cmd/zmmigrate)
tool="$HOME/.local/bin/zmmigrate"
```

以下示例从集群查询入口读取租户 101，向另一个集群的写入口写入租户 202。先确定时间边界、目标租户允许的 `backfill_window`、逻辑保留期和配额。将变量替换为实际凭据文件和时间区间。凭据文件仅包含令牌，按请求重新读取，轮换凭据不需要修改归档。

```bash
tool=${tool:-./zmmigrate}
dir=/backup/metrics-export-001
"$tool" export -dir "$dir" -url http://127.0.0.1:8429/api/v1/read \
  -tenant 101 -token-file /secure/source-read.token \
  -start-ms 1782864000000 -end-ms 1782950399999 -window 30m \
  -match '__name__=~.+' -match 'job=api' -max-part-mib 32
```

把输出 JSON 的 `digest` 独立保存。工具会对每个窗口写入文件、追加 `parts.jsonl` 并同步，在所有分片完成并验证连续性后发布 `manifest.json`。时间单位是 Unix 毫秒，两端都包含。多个 `-match` 取交集，支持 `=`、`!=`、`=~` 和 `!~`。一次响应过大时分割时间窗。若单毫秒仍超限，按互不重叠的标签范围另建任务。源端的多个时间窗不是同一个全局快照，持续变化的历史需固定截止点并另行追平。

```bash
pin=$(cat /secure/metrics-export-001.sha256)
"$tool" verify -dir "$dir" -digest "$pin"
"$tool" import -dir "$dir" -digest "$pin" -url http://127.0.0.1:18428/api/v1/write \
  -tenant 202 -token-file /secure/target-write.token \
  -batch-samples 10000 -batch-bytes 4194304 -samples-per-second 10000
```

- `verify` 本地复核清单、索引、时间范围、样本数和数据摘要。导入在第一次发送前完成全量检查。严禁在导入过程中替换文件。对非默认大分片应沿用足够的 `-max-part-mib`。
- 每个目录同时只运行一个任务。相同导出计划可从已同步的窗口继续。导入按目标和进度续传。部分批次已落盘但 ACK 丢失时可能重放，目标必须支持相同样本幂等重试。`-timeout` 和 `-retries` 分别控制单次请求超时和暂时失败重试。
- 该通道保留可见浮点样本、Stale NaN 和原生直方图，读取 Delta 时得到累计结果。它不迁移租户策略、原始区间身份、授权、审计、元信息和内部汇总来源。不要在同一序列上混入来自另一个通道的原始增量。
- 导入后核对分窗口数、样本总数、边界样本、典型 `rate` 和直方图查询，再做断点重放与重启复核。
