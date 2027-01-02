# ZeroMetrics 0.8.0 集群运维

**新建 v6 集群（`zerometrics/v6`，路由域保持 `ROUTING_VERSION = 5`）需使用新身份、签名配置和空卷。** 默认的[四节点配置](../examples/cluster.yaml)演示三份同步落盘、动态替补和双入口。要直接操作隔离、续发、扩缩容或故障成员追赶，见[在线变更手册](cluster-publication.md)。读写保证和可见性边界见[架构说明](cluster-design.md)。

## 本地演练

以下命令均在本地 OrbStack Linux 的仓库根目录或发行包解压目录中执行。需要 Bash、curl、flock、OpenSSL 和 Python 3.11+，Python 需要 `cryptography`，修改 YAML 的演练另需 PyYAML。使用[构建流程](testing.md)准备虚拟环境和程序，或通过 `ZM_BIN`、`ZM_PYTHON` 指向已有文件。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
if [ -x "$ZMBASE/py/bin/python" ]; then export ZM_PYTHON="$ZMBASE/py/bin/python"; fi
if [ -x ./zerometrics ]; then export ZM_BIN="$PWD/zerometrics"
else export ZM_BIN="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"; fi
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh --smoke
bash scripts/cluster-dev.sh
```

第一次创建 `run/v05/cluster`，第二次用同一套卷重启，均验证写入、查询和租户隔离后退出。最后一条保持服务运行，Ctrl+C 正常停止。脚本不会自动清空已有目录。以下可选参数各用独立目录，但端口相同，每次只运行一套。

| 参数 | 配置及用途 |
| --- | --- |
| 无 | [四节点](../examples/cluster.yaml)，64 个逻辑范围、256 个槽、四个故障域 |
| `--indexed` | [六节点](../examples/cluster-indexed.yaml)，三域各两台，索引日志 |
| `--tiered` | [同步分层](../examples/cluster-tiered.yaml)，独立的原始与汇总对象、淘汰和冷读 |
| `--async` | [异步分层](../examples/cluster-async.yaml)，三节点，确认应用后检查冷读 |

其他配置的路径是 `run/v05/cluster-<参数名>`。例如 `bash scripts/cluster-dev.sh --tiered --bootstrap --smoke`。分层演练用绝对路径和本地 FS 对象存储，缩短补写和汇总窗口便于核对。单机上的多进程和多个回环地址不能模拟独立物理故障域。

| 角色 | 默认实例 | 业务或诊断 HTTP | 其他端口 |
| --- | --- | --- | --- |
| `zm-storage` | store-a 至 store-d | 9430 至 9433 | 127.0.0.2 至 .5 的 9400 |
| `zm-insert` | insert-a、insert-b | 8428、8438 | OTLP/gRPC 4317、14317，管理 9440、9441 |
| `zm-select` | select-a、select-b | 8429、8439 | 管理 9442、9443 |
| `zm-admin`、`zm-repair`、`zm-backup` | admin-a、repair-a、backup-a | 无 | 从工具端直接连接目标 |

在另一个终端设置相同的 `ZM_BIN`，以下命令以默认演练为例。

```bash
bin=${ZM_BIN:-./zerometrics}
root=run/v05/cluster
cfg="$root/deployment.yaml"
trust="$root/deployment.pub"
admin=("$bin" --config "$cfg" --config-public-key "$trust" --role zm-admin --node-id admin-a --operation)
"${admin[@]}" build-info
"${admin[@]}" preflight > "$root/preflight.json"
"${admin[@]}" status > "$root/status.json"
curl -fsS -H "@$root/auth/101.platform.headers" http://127.0.0.1:8429/api/v1/status/cluster
curl -fsSG -H "@$root/auth/101.read.headers" http://127.0.0.1:8429/api/v1/query --data-urlencode 'query=vector(1)'
```

## 部署独立主机

1. 规划唯一 `cluster.id`、`cluster.storage_nodes`、至少三个真实故障域、独立卷目录和对象命名空间。每节点预留 WAL、镜像、回填暂存、归档重试和回收空间。配置中的相对路径相对于**进程工作目录**。生产部署建议使用绝对路径。可选的 `dns_srv` 只更新已授权节点的传输地址，不能改变数据归属。
2. 在 `transport.clients` 列出所有受信客户端，前缀分别为 `insert-`、`select-`、`admin-`、`repair-`、`backup-`。写入和查询的实例数必须与各自 `replicas` 一致。`transport.management` 为每个入口列出单独的 mTLS 地址。内部 RPC 只开放给这些身份。各存储无需互通，网关需要访问存储，运维工具需要访问参与操作的成员。保持各机时钟同步。
3. `transport.identity_dir` 中放 `ca.crt`、本实例 `<id>.crt` 和 `<id>.key`。存储和提供管理端点的网关还需要所有受信客户端的**公开证书**用于匹配指纹。服务端证书 DNS SAN 匹配 ID。不要分发其他节点、JWT 签发方或发布者的私钥。外部 HTTP/gRPC 的接入保护见[租户运维](tenancy.md)。
4. 在每台入口机器执行 `"$bin" --role zm-admin --operation host-id`。在签名输入的 `cluster.instance_hosts` 中将每个网关 ID 映射到该主机的 `host_id`。不指定时签名器使用本机值，适用于演练。主机标识、进程锁和端口必须独立可靠，不能在多台主机上复制同一份机器身份和私钥。
5. 为每个常驻实例提供持久可写的 `--node-state-dir`，默认是与配置同目录的 `.zm-state-<id>`。只读 ConfigMap 必须另配可写目录。这里记录防回滚和未完成发布的状态。入口不存储样本卷。重启时保留状态目录及存储卷。

初次部署仅在发布环境生成签名密钥，准备包含 JWT 公钥路径的 `input.yaml`。公钥和配置须通过独立的信任路径交付。示例中的 `/secure` 仅在签名端可访问。

```bash
"$bin" --role zm-admin --operation keygen --signing-key /secure/publisher.der \
    --config-public-key deployment.pub
"$bin" --role zm-admin --operation sign --config input.yaml --output deployment.yaml \
    --signing-key /secure/publisher.der --config-public-key deployment.pub
```

首版配置自动创建集群内的卷编号。后续必须带上已完成的 `--previous-config`，签名得到的后继只是提案。`--config-public-key` 默认取配置路径换为 `.pub` 扩展名。不要随待验证的配置一起任意替换信任锚。

分别部署各实例，例如在相应主机使用以下命令（除统一二进制 `zerometrics --role ...` 外，也可直接使用源码构建的专用角色二进制 `zm-storage`、`zm-insert`、`zm-select`、`zm-ops`）。启动前可逐条加 `--check-config` 验证签名和本机材料。`--bootstrap` 仅用于初代、首次建卷。普通重启去掉该参数。

```bash
"$bin" --config deployment.yaml --role zm-storage --node-id store-a --http-addr 127.0.0.1:9430 --bootstrap
"$bin" --config deployment.yaml --role zm-insert --node-id insert-a
"$bin" --config deployment.yaml --role zm-select --node-id select-a
```

## 修复、检查点与换盘

```bash
repair=("$bin" --config "$cfg" --config-public-key "$trust" --role zm-repair --node-id repair-a)
"${admin[@]}" checkpoint --shard 0 --admin-timeout 10m
"${repair[@]}" --once --jobs 4 --rate-mib 16
"${repair[@]}" --once --verify-only --tenant 101 --from-slot 0 --to-slot 64
"${repair[@]}" --once --shard 0
```

- `--shard` 是物理槽编号，区间为左闭右开。`--jobs` 为 1 至 64，`--rate-mib` 不得高于 `resources.repair_mib_per_sec`。多个任务可分配不重叠区间。`--progress` 指向独立的本地进度文件，复用时必须匹配签名配置、范围、租户及校验模式。定期巡检应从头覆盖所有槽。
- 不加 `--once` 时按 `resources.repair_interval_secs` 周期运行。新配置发布后重新加载该工具，避免继续用前代访问。演练脚本自带一个修复进程。尽量避免多个任务同时处理同一槽。`--verify-only` 用于核验，不能替代正常修复和备用副本回收。检查点推进每台存储自己的切点，不能代替全局备份。
- 卷丢失时先停掉该身份的原进程、隔离旧盘，准备原路径下的独立空卷。以有效签名配置及同名存储身份加 `--recover-volume` 启动。损坏或待重建槽不计票。用 `zm-repair --once` 修复后复验并执行 `preflight`。只有幸存原生副本满足对应 R 才能重建，例如 `fast` 无法仅凭两个幸存者补回丢失历史。证据不足时使用独立备份。
- 管理员状态字段 `ready` 针对整个存储集合。入口 `unavailable` 列出当前无法满足读或写的槽。服务可用也应检查 `under_replicated`、待删除对象和副本内容。存储的 `zerometrics_rpc_calls_total` 统计主动发起的集群 RPC，应为 0。OpenDAL 后端请求单独计量。

## 整集群备份与恢复

使用稳定环和新的归档路径。给工具主机准备足够空间。备份先排空写入口并为存储固定视图，拿到全部切点和元数据后恢复写入，随后编码并校验独立文件。未取得完整屏障、进程重启或归档校验失败时，不能将部分文件作为完整备份。

```bash
"${admin[@]}" preflight > "$root/before-backup.json"
backup=("$bin" --role zm-backup --node-id backup-a --config "$cfg" --config-public-key "$trust")
"${backup[@]}" --operation backup --archive /backup/zm-cut-001 --admin-timeout 2h > "$root/backup.json"
digest=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["sha256"])' "$root/backup.json")
"$bin" --role zm-backup --operation verify --archive /backup/zm-cut-001 --digest "$digest"
```

将返回的 `sha256` 与备份分开保管，并保存对应的租户和签名配置。恢复用新的集群 ID、全新卷及状态目录，相同虚拟槽数和完整租户集合。保留字典、HA、策略、状态、分层起算边界与单调的授权和策略版本。在新初代配置顶层填入 `restore_from: <sha256>`，完成签名。在每个目标活动存储所在主机离线执行一次，替换 `--to` 为本机身份。

```bash
"$bin" --role zm-backup --node-id backup-a --config fresh.yaml --config-public-key fresh.pub \
    --operation restore --to store-a --archive /backup/zm-cut-001 --digest "$digest"
```

恢复到已存在的非空卷会被拒绝。恢复后按普通重启方式启动，不能加 `--bootstrap`。所有活动节点必须来自同一份归档，部分恢复时即使能满足读票也不开放业务。核对租户、恢复点、查询及副本内容后，用下一代签名发布移除 `restore_from`，再做拓扑调整。

## 日常检查

写入 503 时先查配置有效期、时钟、见证、每环 W、主机和故障域约束、可用空间及同步落盘错误。失败的请求可能已局部落盘，按原样本幂等重试。查询 503 时查各槽 R、固定视图、冷层对象和冲突，见[查询治理](queries.md)。长期未清理的冷层或临时数据要核对全量修复、保留等待、活跃视图和 GC 进度。升级及回退见[升级手册](upgrade.md)。

## v0.8.0 动态节点发现、在线弹性扩缩容与 Kubernetes Operator

### 动态节点发现（`static` / `seeds` / `dns_srv`）

在 `resources.discovery` 中可配置 `mode: static | seeds | dns_srv`、`dns_service`、`seeds`、`poll_interval_ms` 与 `lease_ttl_ms`，配合健康探活维护节点状态（`joining` / `healthy` / `draining` / `unreachable`），并通过 `GET /api/v1/status/cluster` 的 `discovery` 字段实时暴露。

### 最小迁移在线扩缩容与控制面 API

- **最小迁移 RF3 重平衡**：采用加权 Rendezvous 哈希在保持三副本与跨故障域约束的同时最小化数据迁移（N→N+1 仅迁移约 `1/(N+1)` 副本，缩容仅疏散下线节点且拒绝破坏 RF3/最小可用区约束）。
- **CLI 与 HTTP 控制面**：可通过 `zm-ops --role zm-admin --operation scale-add|scale-remove|rebalance|scale-status` 执行端到端重叠代双写、在线历史数据迁移、切流与退役；也可通过 `POST /api/v1/admin/cluster/scale`（`{"action":"add|remove|rebalance","nodes":[{"id","address","zone"}]}`）触发扩缩容计划，并通过 `GET /api/v1/status/cluster` 的 `reshard` / `autoscale` 字段轮询迁移阶段与槽进度。

### Kubernetes Operator（`deploy/operator`）

`deploy/operator` 提供零外部 Go 依赖的 Kubernetes Operator 与 `ZeroMetricsCluster` CRD（`zerometrics.io/v1alpha1`）：

- 自动协调 Storage `StatefulSet`、Headless `Service`（用于 `dns_srv` 发现）、`zm-insert` / `zm-select` `Deployment`、确定性哈希 `ConfigMap`，以及通过 `spec.agent` 原生托管的 `zeroagent` 采集分片 `StatefulSet`（自动绑定 `http://<cluster>-insert:8428/api/v1/write` 并默认启用 RW v2 + Zstd，详见 [ZeroAgent 0.8.0 手册](zeroagent.md)）。
- **安全扩缩容门控**：扩容先等待新 Pod `Ready` 再触发 `POST /api/v1/admin/cluster/scale`；缩容先触发疏散并轮询 `GET /api/v1/status/cluster` 直到对应 `operation_id` 的 `reshard.phase == "completed"` 后才缩减 `StatefulSet`，瞬时 HTTP 错误或陈旧状态绝不误缩容。
- **零重启配置热更新**：当 `ConfigMap` 哈希变更且启用 `spec.hotReload.enabled: true` 时，自动向就绪 Pod（含托管的 `zeroagent` Pod）发起 `POST /-/reload` 而非滚动重启。
