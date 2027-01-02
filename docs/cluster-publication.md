# ZeroMetrics 0.8.0 故障隔离与在线变更

**要在任意一台存储故障后仍然同步落盘三份，使用 `all` 并确认 `w3_single_failure_slots == virtual_slots`。** 下面的[四节点示例](../examples/cluster.yaml)适用于本地演练。生产机的地址、磁盘和故障域必须真实独立。正常发布、隔离或扩缩容都不会下调写入确认数。

> **提示（v0.8.0 自动扩缩容协调器）**：除下方手工两阶段双写发布流程外，v0.8.0 还提供了自动化最小迁移 RF3 扩缩容接口（`zm-ops --role zm-admin --operation scale-add|scale-remove|rebalance|scale-status`、`POST /api/v1/admin/cluster/scale` 与 Kubernetes Operator 安全缩容门控），底层严格复用同一套双写 → 历史验证 → 切流 → 退役状态机并由 RAII 互斥锁保护，详见[集群运维手册](cluster.md#v080-动态节点发现在线弹性扩缩容与-kubernetes-operator)。

| 情况 | 应做的事 | 仍须满足的条件 |
| --- | --- | --- |
| 一个保留成员离线 | 照常发布，检查 JSON `isolated` | 前后两代存储各有严格多数，新加入和正式退役的成员都到场 |
| 已确认异常但进程可达 | 发布时加 `--isolate store-d,select-b` | 隔离对象必须在前后两代都有身份 |
| 不允许跳过任何成员 | 加 `--require-all`，与 `--isolate` 互斥 | 任意失联都会让该次操作失败 |
| 正常扩缩容 | 先启用双写，再发布目标稳定版 | `plan` 显示 `rolling: true`，逐槽的历史和新写入覆盖成立 |
| 发布者退出、断网或超时 | 使用同一父版本、提案和回执路径重跑 `publish` | 保留签名文件、节点状态目录和回执，在提案有效期内恢复发布。持久化投票后不能改签其他提案 |
| 已隔离成员重新上线 | 使用每一代完成回执逐代补齐，再运行数据修复 | 过期中间版本只用于追赶，不能恢复业务服务 |

## 先看可用性

`zm-admin --operation status` 的 `ready` 检查整套存储，严格程度高于单个业务入口。`preflight` 在整套验证不通过时返回非零。`/-/healthy` 只能说明进程存活。负载均衡应使用各入口自己的 `/-/ready`，故障中还应采样真实写入和查询。失去见证的存储还会拒绝基于平台令牌的 `/metrics` 和 `/api/v1/status/cluster`。运维可用 mTLS 管理端点执行追赶。缺少任一槽的必要覆盖时可能收到 503。

- 三主机、三故障域时，只有三台存储无法容忍一台损失后继续 W3。四台分布在四个域或六台均分在三个域时，可以为每个原生所有者选择符合约束的替补。`standby: true` 不算可写节点。新旧环共存时要同时检查两环。
- 有候选的槽按两份原生副本读。替补参与持久化和修复，不直接替代查询读票。两台原生节点同时不可用时，即使仍有三台以上机器存活，也不能以两个临时副本拼成三票。详见[读写相交条件](cluster-design.md#持久化与可见性)。
- 每个入口从当前配置的存储取得严格多数见证，按探测**发起**时间计 4 秒。入口和存储同时检查单调时钟期限和签发时的绝对截止时间，先到者为准。休眠后不能把原剩余时间重新加到当前时间上，延迟的回复也不能延长授权。发布者先关闭旧读和写路径，并在隔离时等旧权限过期。隔离存储还要加上配置允许的时钟偏差。断网初期存在有界窗口，`completed: true` 表示相应屏障已完成。未完成回执只能由发布者推进已投票的成员。新状态目录不能据此启动，投放挂载文件也不能提前切换。持久化了切换进度的原进程仍可正常重启并继续。
- 网络超时、断连会再次探测。签名、版本、绑定或本地校验冲突应查明原因，不能将业务拒绝当成成功票。不可达成员不必立刻从配置中删除。它保留原身份和固定份额，等追赶后再正式排空。

### 冷启动与恢复发布

修改租户、权限或存储绑定时，节点可能需要重开数据卷。管理端口要等 WAL 和相关的 OpenDAL 数据重放完成后才可用。新发布仍要求前后两代都有存储多数。对于已有未完成回执的冷切换，如果存储多数尚未恢复，发布者在 `--admin-timeout` 内重新探测，并且每轮重新计票。自动隔离不会把不同轮次的在线节点合成多数。多数恢复后，落后的少数节点仍须通过独立的连通性检查。

给 `--admin-timeout` 留足重放、在途请求排空和旧授权失效的时间。若超时，保留原提案、父版本和未完成回执，用相同路径重试，不能手工改写 `completed`。`--require-all` 对缺席成员直接报错。仅调整放置的滚动变更不经过冷启动。

## 演练一次在线权重调整

在[集群运维](cluster.md#本地演练)启动的默认演练环境中，另开一个 OrbStack 终端，在相同工作目录执行。使用新建的演练集群，指定相同的 `ZM_BIN` 和带 PyYAML 的 `ZM_PYTHON`。先把 `store-d` 的放置权重从默认 100 改为 200，保留旧环供双写。每轮更换文件名，归档前一代完整配置。

```bash
bin=${ZM_BIN:-./zerometrics}
py=${ZM_PYTHON:-python3}
root=run/v05/cluster
trust="$root/deployment.pub"
key="$root/publisher.der"
test -f "$root/genesis.active" || cp "$root/deployment.yaml" "$root/genesis.active"
current="$root/genesis.active"

"$py" - "$root" <<'PY'
from pathlib import Path
import sys
import yaml
root = Path(sys.argv[1])
doc = yaml.safe_load(Path("examples/cluster.yaml").read_text())
layout = doc["cluster"]
previous = {n["id"]: n.get("weight", 100) for n in layout["storage_nodes"]}
for node in layout["storage_nodes"]:
    if node["id"] == "store-d":
        node["weight"] = 200
(root/"stable.input").write_text(yaml.safe_dump(doc, sort_keys=False))
layout["routing"]["previous"] = previous
(root/"dual.input").write_text(yaml.safe_dump(doc, sort_keys=False))
PY

admin=("$bin" --role zm-admin --config-public-key "$trust")
prepare_change() {
    local phase=$1
    "${admin[@]}" --operation sign --config "$root/$phase.input" \
        --previous-config "$current" --signing-key "$key" --output "$root/$phase.proposal"
    "${admin[@]}" --operation plan --node-id admin-a --config "$current" \
        --next-config "$root/$phase.proposal"
}
publish_change() {
    local phase=$1
    shift
    "${admin[@]}" --operation publish --node-id admin-a --config "$current" \
        --next-config "$root/$phase.proposal" --signing-key "$key" \
        --output "$root/$phase.active" --jobs 4 --admin-timeout 10m "$@"
}
prepare_change dual
```

检查输出中的 `moved_slots`、`dual_write`、`rolling` 和 `w3_single_failure_slots`。预期双写和热切换都为真，四节点示例全部 256 个槽有单机保护。下面每一个 `publish_change` 都要确认返回成功且 `completed: true` 后再执行下一步。示例假设 `isolated` 为空。`stable` 计划应显示 `coverage_required: true`，最终回执应有 `coverage_digest`。

```bash
publish_change dual
current="$root/dual.active"
prepare_change stable
publish_change stable
current="$root/stable.active"
"${admin[@]}" --operation preflight --node-id admin-a --config "$current" > "$root/preflight.json"
cp "$current" "$root/deployment.new"
mv "$root/deployment.new" "$root/deployment.yaml"
```

发布命令使用内部 mTLS 直接激活各成员。最后两行仅更新演练时挂载的文件。跨机部署应分发**完整回执**，原子替换各自的挂载文件，并以最新配置重新启动或调用独立修复工具。例中的 `deployment.pub` 仍为原信任锚。保留 `genesis.active`、`dual.active` 和 `stable.active`，以便离线成员补齐各代。正式发布中还要归档每个提案。签名有效期默认一天，`cluster.lease_seconds` 最长七天，从签名时起算。到期前用同样的发布流程续发当前布局。

## 扩容、缩容与拆分

1. 扩容时先准备新节点的独立数据目录、证书和受信地址。将其写入目标 `cluster.storage_nodes`，配置唯一 ID、真实故障域和权重。使用 `cluster.routing.previous` 记录**所有原活动节点**的原始权重。签名时自动填入上一代的范围数。已经注册的预备节点可直接去掉 `standby` 标记。
2. 若是全新的身份，首次以双写提案和父配置启动该节点。下例中的路径和节点名需对应实际提案。它在授权激活前只参与管理流程。第一次成功初始化后，重启不再加 `--join`。

```bash
"$bin" --role zm-storage --node-id store-e --config "$root/dual.proposal" \
    --config-public-key "$trust" --previous-config "$current" --join \
    --http-addr 127.0.0.1:9434
```

3. 激活双写版。查询仍按原环读取。可先运行独立修复来减少切换时的回填工作。然后删除 `routing.previous`，签发目标稳定版。`publish` 会再次验证固定历史切点、补齐差异、核验写入目标并生成覆盖摘要。如果某槽缺少必要历史，保持双写，恢复足够来源后重试同一提案。
4. 缩容时目标中先保留将退出的 ID，改为 `standby: true`，同样先双写后稳定。查看该节点 `slots`、`pending_deletes` 和 `pending_purges`。旧读退出、后台回收完成后，第三次单独发布才从存储清单中移除它。确认 `unconfirmed_retirements` 为空，核实旧节点退出后再处置卷。至少保留三台活动存储。缩至三台会失去动态替补保护。
5. 调整 `routing.ranges` 可在不改变 `virtual_slots` 的前提下按等宽范围拆分或合并，遵循同一双写流程。范围数应为不大于虚拟槽数的 2 的幂。不要混入授权、配额或资源调整。此类变更单独发布。它会短暂阻止新请求，等待旧写入完成并取消在途查询，包括其他租户的查询。被中断的查询可能收到 503，待新配置就绪后再按授权重试。

## 隔离后追赶

假定 `store-d` 在上面两次发布中均被隔离。先用它原有的卷、状态目录和最初配置启动，让其管理端点可达。此时不要通过删除状态文件、`--bootstrap` 或复制其他卷跳过版本保护。以下命令使用发布时的信任锚和已完成回执。

```bash
"${admin[@]}" --operation catch-up --node-id admin-a --to store-d \
    --config "$root/genesis.active" --next-config "$root/dual.active"
"${admin[@]}" --operation catch-up --node-id admin-a --to store-d \
    --config "$root/dual.active" --next-config "$root/stable.active"
"$bin" --role zm-repair --node-id repair-a --config "$root/stable.active" \
    --config-public-key "$trust" --once --jobs 4
"${admin[@]}" --operation preflight --node-id admin-a --config "$root/stable.active"
```

只执行缺失的代次。也可以逐代原子投放为该成员签发的已完成回执，等待每一代确认后再继续。`isolated_at_publication` 是历史记录，不表示该成员现在仍然离线。通过当前成员状态、入口就绪度、实际读写及修复复验判断恢复情况。

写入口监控 `zerometrics_handoff_sent_total`，存储观察 `zerometrics_handoff_received_total`、`zerometrics_handoff_committed_total` 和 `zerometrics_handoff_retired_total`。分别对应到达、持久化且完成应用的临时写入分组，以及回收的槽。提交计数包含幂等重试，不能用作唯一采样数。保持修复运行，等待两次全量复验和 `handoff_grace_secs`，确认原副本与临时数据均已妥善处理。不要手工清理临时 WAL。
