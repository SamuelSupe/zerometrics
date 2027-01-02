# ZeroMetrics 0.8.0 租户与冷热分层运维

单机使用一个 HTTP 入口。集群把 Remote Write 和 OTLP 发给 `zm-insert`，PromQL、Remote Read 和租户状态查询发给 `zm-select`。**集群的租户变更走签名发布**。以下单机管理 API 仅适用于单机，不能用来改写集群配置。

## 部署边界

- 使用全新目录、唯一集群身份和独立备份。单机配置 `cluster_id`，集群配置 `cluster.id`。每租户独立维护字典、索引、原始段、Delta、汇总、归档和配额。租户共享进程和存储节点，物理隔离需分别部署。
- `tenants` 至少列出一个租户。ID 使用规范的正十进制字符串，最大 18446744073709551615，禁止前导零、多值和重复编号。单机在首次初始化后使用持久化在线目录。集群以签名配置中的全量租户集合为准。
- 卷需支持文件锁、原子重命名、文件与目录同步。单机备份放在 `node_resources.backup_dir`，集群备份使用独立的 `zm-backup` 工具。对象服务的历史版本、额外备份和密钥生命周期由运维方管理。

## 身份与权限

HTTP 传一份 `X-Scope-OrgID` 以及 `Authorization: Bearer <token>`。gRPC 使用小写元数据 `x-scope-orgid` 和 `authorization`。`tenant_id` 等业务标签对归属没有影响。纯标量、标签枚举、状态和诊断同样需要授权。健康探针 `/-/healthy` 与 `/-/ready` 不返回业务数据。

**JWT 模式**。集群使用 EdDSA，`auth.key_ref` 指向原始 32 字节 Ed25519 公钥。租户可用 `authentication: {type: jwt, public_key: /keys/tenant101.pub}` 指定独立公钥。发布器读取并签入公钥，网关只做验证。JWT 签发密钥、部署签名密钥和内部 mTLS 证书相互独立。单机使用 HS256，`auth.key_ref` 指向至少 32 字节的共享密钥。令牌必须包含非空 `sub`、配置匹配的 `iss` 和 `aud`、Unix 秒的 `exp`、字符串 `tenant`、数值 `auth_epoch` 以及以空格分开的 `scope`。如有 `nbf` 也要生效。请保持节点时钟同步。生产环境由受信签发服务发放单一租户、最小权限的短期令牌。独立的集群使用不同签发密钥或受众。不要将示例签发器、密钥文件或平台令牌交给业务端。

**网关模式**使用以下配置。`identity_dir` 放置 `ca.crt`、`server.crt`、`server.key` 和与 `gateway_identity` 同名的 `edge-a.crt`。服务端校验证书链并固定网关叶证书。网关应移除客户端提交的内部字段，完成身份校验后再设置租户和 `x-zm-subject`、`x-zm-scope`、`x-zm-auth-epoch`、`x-zm-expiry`（Unix 秒）。此模式要求入口连接使用双向 TLS。集群内部节点证书仍由 `transport` 独立管理。

```yaml
auth:
  mode: trusted_gateway_mtls
  identity_dir: /etc/zerometrics/gateway
  gateway_identity: edge-a
```

下表中的租户管理、临时授权和租户备份变更为单机能力。集群 `platform` 用于平台诊断和集群状态，`operate` 可查看本租户的状态、用量和慢查询并取消查询。变更集群配置还须具有相应的发布权限和签名密钥。集群只提供适用的状态与数据端点。

| scope | 允许的操作 |
| --- | --- |
| `write` | Remote Write v1/v2，OTLP Metrics HTTP/gRPC |
| `read` | 即时与范围查询、`/api/v1/format_query` 与 `/api/v1/parse_query`、Remote Read、元信息、标签（含 `U__` UTF-8 解码）、序列和只读兼容探测 |
| `temporary_read` | 仅在主体和临时授权有效期都匹配时查询 |
| `operate` | 查看本租户目录、审计和用量，启用、只读、冻结，查看慢查询、取消查询和执行单机检查点 |
| `platform` | 创建租户、完整更新租户配置、撤销凭据，访问平台指标和集群状态 |
| `archive` | 查看对象发布、验证、回收和缓存状态 |
| `grant` | 发放或撤销限时只读权限 |
| `export` | 创建独立租户备份，或单独批准读出源备份 |
| `restore` | 将已获授权的备份恢复为新租户 |
| `delete` | 申请删除、撤回、确认永久清理以及查看删除状态 |

`platform` 不隐含读写权限。鉴权失败为 HTTP 401，已识别身份但租户格式错误为 400，未知租户、代次不符、越权或禁止访问为 403，配额耗尽为 429，目录或必要分片、对象不可用为 503。对应 gRPC 状态依次为 `UNAUTHENTICATED`、`INVALID_ARGUMENT`、`PERMISSION_DENIED`、`RESOURCE_EXHAUSTED`、`UNAVAILABLE`。429 和 503 的重试需服从调用方截止时间。

## 集群租户发布

以[四节点配置](../examples/cluster.yaml)为例，修改完整的签名输入并执行[提案、规划和发布](cluster-publication.md)。保持路由不变，单独处理授权和配额。权限变更会排空旧写入并取消在途查询，查询入口可能短暂返回 503。失联入口在多数见证到期后拒绝服务。`completed` 为真之后才把该版视作撤权完成。

| 操作 | 配置约束 |
| --- | --- |
| 新增 | 分配新 ID，`auth_epoch`、`policy_version`、`quota_version` 从 1 起，缺省为 1 |
| 修改租户 | 每次变更 `auth_epoch` 加 1，重新签发对应凭据。策略或绑定变更同时让 `policy_version` 加 1，额度变更同时让 `quota_version` 加 1 |
| 状态 | `state` 可用 `active`、`read_only`、`frozen`。或单独用 `enabled: true/false` 指定启用或冻结 |
| 撤权 | `cluster.revoked_subjects` 对所有租户生效，租户内的 `revoked_subjects` 只针对该租户。存储也检查请求的主体与版本 |
| 申请删除 | 设置 `delete_after` 为 UTC Unix **毫秒**，不早于签发时间加 `node_resources.deletion_grace`。该代即阻止业务读写，期间不得更改数据策略、限额和绑定 |
| 取消或永久清理 | 清理前去掉 `delete_after` 并显式选择恢复状态。过宽限期且无保留锁后，保留原截止时间并设 `purge: true`。保留墓碑，禁止复用 ID |

删除状态使用 `GET /api/v1/status/deletion`。逻辑不可访问与物理完成分别核对，离线持有者、未删除的远端对象和独立备份都需要跟踪。新层的 `tier_since`、旧存储绑定的 `binding_history` 由签名器根据上一版生成或校验。保留此前版本及对应读取能力。

## 单机创建与变更租户

以下命令在 OrbStack Linux 运行，沿用[快速启动](../README.md)生成的短期凭据和 `http://127.0.0.1:8428` 地址。

对 `/api/v1/admin/tenant/<动作>` 发送 JSON POST。每次提供非空 `reason`，最多 1024 字节。创建使用尚未分配的 ID 和代次 0。未给 `state` 时直接启用，也可创建为 `creating` 再显式启用。下例演练创建、启用与读取当前状态。

```bash
base=http://127.0.0.1:8428
auth=run/local/auth
admin="$base/api/v1/admin/tenant"
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 0
curl -fsS -H @"$auth/303.platform.headers" "$admin/create" \
  --json '{"reason":"项目开通","tenant":{"id":"303","name":"example","state":"creating"}}'
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 1
curl -fsS -H @"$auth/303.operate.headers" "$admin/activate" --json '{"reason":"配置核对完成"}'
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 2
curl -fsS -H @"$auth/303.operate.headers" "$base/api/v1/status/tenant"
```

创建后的 `auth_epoch` 为 1，后续成功变更均使用响应中的新代次。旧凭据和读票据立即失效，缓存命中也要按新授权复核。代次切换释放旧请求占用的并发名额与队列预留，当前速率窗口已消费的额度继续记账。集群目录在变更时先阻止新授权，逐片完成屏障，再发布新记录。遇到超时先核实目录实际代次和状态，避免盲目重复变更。对象存储不可用时仍能冻结租户和撤销权限。

| 动作 | 请求与结果 |
| --- | --- |
| `update` | 提交完整 `tenant` 定义，保持 ID 和状态。省略的可选字段按默认值处理。可从 `status/tenant` 的 `data.record.tenant` 复制后修改 |
| `read-only`、`freeze`、`activate` | 分别进入只读、冻结、启用。冻结会停用业务读写及破坏性维护。只读仍可查询，后台可继续维护 |
| `revoke` | 提高授权代次，清空临时授权 |
| `grant-read` | 另传 `subject` 和绝对毫秒时间 `expires_at_ms`。最长由 `node_resources.max_temporary_read` 控制，默认 1h。给该主体签发新代次的 `temporary_read`，不要同时授予长期 `read` |
| `revoke-read` | 另传 `subject`，立即撤销对应临时授权并提升代次 |
| `delete`、`cancel-delete`、`purge` | 分别进入待删除、取消并恢复到冻结、过宽限期后执行不可逆清理 |

`policy_version`、`quota_version` 和存储绑定版本分别跟踪策略、资源和对象位置。修改层的规则、存储类型或时间间隔时用新层名，保留已有层。新增层可传 `effective_at_ms`，要求不晚于当前时间并对齐所有新增层的 UTC 窗口起点。省略时取最近的共同边界。该边界之前的窗口不会伪装成新层的完整历史。已封存或已回收的区间不会因放宽 `backfill_window` 而重新开放。分级统计语义和补写约束见[单机运维](operations.md#分级与降采样)。

## OpenDAL 存储绑定

参考[完整配置](../examples/object-storage.yaml)。在单机或集群清单顶层配置 `object_stores`、`node_resources` 和 `tenants`。默认只保留本地数据。每个冷层要声明 `storage: {type: object, evict_after: 7d}`，同时给租户配置获准使用的 `storage_binding`。原始段单独配置 `policy.raw_storage: {type: object, evict_after: 1d}`。淘汰年龄至少覆盖补写窗口，并小于非零的原始保留期。确认上传、完整性和本地清单发布后才可淘汰。查询保持原始分辨率。

- `service: fs` 使用绝对路径 `root`，适合功能测试。集群各存储节点可以使用各自的文件系统。`service: s3`（兼容别名 `minio`）、`gcs`、`azblob`（别名 `azure`）、`oss` 与 `cos` 需要已创建的桶/容器及对应区域、端点、无前导斜线的 root 与凭据文件（或直接使用无静态密钥的 `credential_mode: ambient`，见下文 [v0.8.0 多云无密 IAM](#v080-多云无密-iam-与-oidcjwks-标签级-rbac)）。业务部署使用 HTTPS，示例中的 HTTP 仅用于隔离的回环环境。
- `credential_ref` 指向写入凭据，读、删可分别使用 `read_credential_ref` 和 `delete_credential_ref`。省略时回退到写入文件。内容为 JSON，包含字符串 `access_key_id`、`secret_access_key`，可选 `session_token`。仅服务进程可读，轮换时原子替换并保留旧对象的访问权。`encryption_key_ref` 传给 S3 的 KMS 密钥参数。不要在 YAML、日志或命令行写明文凭据。
- `allowed_tenants` 为空时允许该平台配置的租户选用此绑定。设置为非空数组时只允许列表中的 ID。单机对象前缀为 `<root>/<cluster_id>/tenants/<id>/shards/<shard>/`，集群为 `<root>/<cluster_id>/nodes/<node_id>/tenants/<id>/shards/<shard>/`，同一绑定可以供多个租户使用。禁止把一个绑定放在另一个绑定的租户树内。
- 读身份需要精确读取、Range、元信息和清理确认所需的历史版本列举权限。写身份需要创建，删除身份需要删除。注册新冷层或变更目的地时探测创建、读回、元信息、范围读取、删除以及后端声明的条件创建。探测对象的元信息、完整读取、范围读取和删除后存在性检查若遇到 OpenDAL 标记的临时错误，会在原期限内等待 10 毫秒并重试该次读取一次。此重试不适用于条件创建、删除、业务查询或永久性错误。集群在发布前逐一验证数据投票节点。初始配置的连接能力在后台探测，`--check-config` 只证明本地配置有效。
- 变更桶、根、区域、地址或 KMS 密钥时增加 `version`，将旧定义保留在 `previous`。单机使用 `update` 更新，集群在新配置中选择 `storage_binding_version`，同时更新该租户的授权与策略版本。集群允许每个 `cluster.storage_nodes[]` 使用独立的 `object_stores` 定义，保留一致的逻辑绑定及版本。在旧快照、历史对象、待删除对象和相关备份均确认无影响前保留旧配置与密钥。
- 一个对象包含可单独校验的压缩块和索引，主清单持有摘要及不可变位置。清单发布前不会淘汰最后的本地汇总。存在有效本地副本时可校验后重建损坏对象。所需数据没有有效副本时返回 503。不要设置早于数据库清理的桶生命周期规则。每台机器独立写入、校验与回收自己的对象，三份独立归档需要预留接近三倍容量。仍需配置后端冗余、备份和未完成分段上传清理。

`GET /api/v1/status/archive` 返回该租户的层、水位、已发布对象、版本、缓存、探测、修复和错误状态。集群按物理槽返回，每槽 `replicas` 展开本次可读节点的明细，`replicaCount` 为观测到的副本数。查看 `raw.remoteOnly` 和 `raw.localBytes` 核实原始块是否已实际淘汰。监控待发布窗口、未清理对象、`repairRequired`、`lastError`、`failures` 以及回源字节。同一授权代次内，完全重叠的在途范围请求共用一次下载。`joinedReads` 统计合并次数，`inFlightReads` 显示当前在途范围数。最后一个读者离开后中止下载。通过 `:zm:` 派生指标选择精度。原始数据到期后按原始保留边界查询，即使汇总仍然存在。请求跨度和 Grafana 步长不会触发近似替换。

## 高可用采集去重

默认独立保存所有上报序列。双 Prometheus 部署时，在目标租户上启用 `ha`，两端写入相同的采集组标签和不同的副本标签。例如在租户定义中添加

```yaml
ha:
  cluster_label: cluster
  replica_label: __replica__
  failover_timeout: 30s
  max_clusters: 1024
```

**集群**允许两端都写入，保留原始采集端标签、分别计量。`dedup_window` 是 `failover_timeout` 的别名。两项标签均非空时，同一采集组的逻辑序列路由到同一槽。副本数据先按原始身份合并，再按 UTC 对齐的事件时间窗口选择最早观测到的来源，同时间取来源名较小者。保留该来源在窗口内的每个样本，输出时去掉副本标签。窗口起点可能早于选择器起点，先取完整的选择上下文再裁剪。缺少任一标签时按普通序列处理。汇总封存遵循同一来源选择，原始 PromQL 不会自动切换到降采样层。既有租户不能原地修改 HA 投影。

**单机**的 Remote Write v1 和 v2 在计费和路由之前选择当前采集副本。按租户和采集组维护持久化选择，超时后允许新副本接管。超时可设为 100ms 至 24h，建议覆盖多次抓取周期和正常网络抖动。获选序列保留采集组标签并移除副本标签。没有成对标签的序列按普通写入处理。被抑制的样本通过 `x-zerometrics-ha-dropped` 反馈，纯抑制可返回 204。可从账本查看 `haFailoversTotal`、`haDroppedSamplesTotal`。该功能针对采集端重复上报，集群的物理副本仍由查询和修复路径去重。

单机 `failover_timeout` 从本机接收候选并做出选择时起算。该时刻早于写入副本的 WAL 确认。若落盘延迟长于这个窗口，上一份写入返回成功后，下一份请求仍可能立刻切回另一个采集端。部署时应考虑采集间隔、发送重试、网络抖动和同步落盘长尾。租约不能把两个带不同采集时间戳的样本自动归为同一次抓取。

## 配额与排查

`tenants[].quotas` 的字段是可选正整数，省略表示未单设该项。租户仍受节点与查询引擎上限约束。`GET /api/v1/status/usage` 包含当前入口队列、配置、本地配额账本和可读取分片的存储计量。`ledger` 是启用的配额计量，未启用某项时不能将其零值解释为零业务量。`shards[].objects` 中以 `nodeCache` 开头的字段按节点统计，不能简单跨片相加。缓存、探测、归档和入口指标会随进程或租户实例重开而重置。

集群的 `GET /api/v1/status/usage?local=true` 只返回命中网关的用量。写入口始终返回本地视图。按 `gateway` 和 `generation` 分组，采集全部入口，分别累加同类计量。不要混加不同代次的计数，也不要把入口账本当成存储已经落盘的副本数。

| 范围 | 设置项与执行方式 |
| --- | --- |
| 写入 | `samples_per_second`、`decoded_bytes_per_second`、`queued_bytes`。Remote Write 按 Snappy 或 Zstd 解压后的请求，OTLP HTTP 按解压后的 Protobuf，gRPC 按解码消息的规范编码长度计。按秒计量，排队额度在请求完成或过期后释放 |
| 新时序 | `new_series_per_second` 按物理槽分配，零头份额按秒轮换。`registered_series` 为各槽的固定字典预留，达到上限后仍可写入已有序列。局部热点可能比总预算更早受限 |
| 查询 | 并发、队列、超时、时间跨度、点数、响应字节、序列和内存见[查询治理](queries.md)。未配置排队等待时并发超额直接拒绝。显式样本预算会绕过无法逐点计费的批量计算和结果缓存 |
| 冷读 | `cold_read_mib_per_second`、`cold_read_bytes`、`cold_read_requests`、`cold_read_concurrency`。前两种字节单位分别为 MiB/s 和单请求字节。索引和数据都计入回源，命中压缩缓存仍受解码预算限制 |
| 空间 | `local_bytes`、`remote_bytes`、`temporary_bytes`。分片独立预留，远程有效对象与待回收对象分开显示。为历史版本、重写、共享日志和独立备份另留空间 |
| 归档与缓存 | `archive_mib_per_second`、`archive_concurrency`、`cache_bytes`。同一节点上按租户共享额度。大对象可先完成发布，后续任务等待额度恢复。缓存允许借用空闲份额，争用时优先回收超出份额的条目 |

集群 `cluster.quota_strategy` 默认 `strict_static`。把样本、解码字节和排队字节分给各写入口，把查询并发、队列和冷读速率分给各查询入口。各类身份按 ID 排序，余数依次分配。离线入口不出借份额。`elastic_local` 另按 `cluster.burst_percent` 为各自的非零份额增加突发额度，可能短时超过总预算。单请求上限仍由当前入口检查，容量独立按槽预留。单机使用本地持久化账本。

节点资源位于 `node_resources`。默认最多 4096 个未清除租户，创建和恢复都要预留容量。默认磁盘安全余量 256 MiB，触及 `minimum_free_mib` 时节点会保护共享磁盘。默认归档并发 4、冷读并发 16、索引缓存 256 MiB、SSD 缓存 100 GiB。`index_cache_mib` 和 `disk_cache_gib` 可设为 0。`archive_block_kib` 默认 512，`archive_target_mib` 默认 256，`archive_max_wait` 默认 60s。`archive_range_kib` 默认 4096，设为 0 则逐块回源。`--no-zerolang` 关闭本机原生内核，`--no-batch-queries` 关闭批量求值。各开关独立。

## 独立备份与恢复

以下 API 仅用于单机。集群使用[整集群备份与恢复](cluster.md#整集群备份与恢复)。

`POST /api/v1/admin/tenant/backup` 在目标租户的写入和维护屏障内固定来源。备份卷包含一个按摘要命名的目录，其中 `ROOT` 绑定源身份和每片文件摘要，`*.zmt` 保存字典、样本、元信息、Delta 边界、来源顺序及已读取并校验的历史列。无需本机 WAL 或其他租户数据。备份期间目标租户写入可能等待或返回可重试错误。单次内部授权最多 120 秒，仍受凭据有效期和请求截止时间约束。大型数据集应先验证能在期限内完成操作。

以下示例对应 `examples/standalone.yaml` 的租户 101，恢复为从未使用过的 404。恢复对象层时必须传入与备份一致的完整 `policy`，并为目标选择独立获准的 `storage_binding`。示例通过标准输入提交请求头，避免把源令牌直接展开到进程参数。

```bash
base=http://127.0.0.1:8428
auth=run/local/auth
admin="$base/api/v1/admin/tenant"
backup_id=$(curl -fsS -H @"$auth/101.export.headers" "$admin/backup" \
  --json '{"reason":"季度恢复演练"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["data"]["backup_id"])')
python3 scripts/tenant_dev.py --dir "$auth" --tenant 404 --epoch 0
{
  cat "$auth/404.restore.headers"
  sed -n 's/^Authorization:/X-ZM-Source-Authorization:/p' "$auth/101.export.headers"
} | curl -fsS -H @- "$admin/restore" \
  --json "{\"reason\":\"恢复演练\",\"backup_id\":\"$backup_id\",\"source_tenant\":\"101\",\"tenant\":{\"id\":\"404\",\"name\":\"restored\"}}"
python3 scripts/tenant_dev.py --dir "$auth" --tenant 404 --epoch 2
curl -fsS -H @"$auth/404.operate.headers" "$base/api/v1/status/tenant"
```

网关模式为源授权单独传入 `x-zm-source-subject`、`x-zm-source-scope`、`x-zm-source-auth-epoch` 和 `x-zm-source-expiry`。恢复目标的初次授权为代次 0。源与目标分别审计。无汇总层时支持在单机与集群之间迁移。含汇总层时仅支持相同部署类型，必须匹配源策略。历史版本的迁移与兼容性边界见[数据迁移](migration.md)。在同一授权目录下使用不同目标 ID。目标进入 `creating` 后仅按同一摘要与相同目标定义重试。所有目标分片完成字典、路由和对象校验后才开放读取，成功代次为 2。恢复中断时先检查 `data.record.restoring`、权限、空间、凭据和对象后端，再以相同参数重试。不要手工激活、改写目录或替换在线分片映像。

备份包含数据的独立副本。`independent: true` 表示内容独立于原对象，备份卷仍需部署在独立故障域。完整集群备份和隔离恢复见[集群运维](cluster.md#整集群备份与恢复)。

## 单机撤回与永久清理

1. `delete` 后立即禁止新的业务访问，`delete_after` 给出可开始永久清理的时间。`node_resources.deletion_grace` 默认 24h。需撤回时先调用 `cancel-delete`，复核后再 `activate`。设置 `retention_hold: true` 会阻止物理清理，需先撤回删除、以 `update` 解除保留，再重新申请。
2. 宽限期过后须另行授权 `purge`。一旦 `purge_started_at` 存在即不可撤回。后台依据已登记引用重试，保留 ID 墓碑。`node_resources.gc_grace` 默认 1h，集群另外保护在途读票据、迁移、快照和备份。
3. 使用新代次的 `delete` 权限查询 `GET /api/v1/status/deletion`。`logicalInaccessible` 表示业务访问已阻断。`physicalComplete` 在受管范围清理确认后才为真。`blockers` 可包括取消期限、本地 WAL 和待回收对象、旧快照、失联节点、提供方历史版本、独立租户备份等。查看 `status/tenant` 的审计区分申请人、时间、原因和结果。
4. 归档清理不会擅自删除独立备份。宕机遗留的未发布暂存目录由带锁的清理任务识别。处理备份保留、后端对象版本或已退役卷时遵循各自保留策略，核实共享恢复链安全。运维方另行复制的文件、设备快照、外部密钥及外部备份不属于在线进程可确认的清理范围。

## v0.8.0 多云无密 IAM 与 OIDC/JWKS 标签级 RBAC

### 多云对象存储与无静态密钥 Ambient IAM

`object_stores.<name>.service` 现已统一支持 `fs`、`s3`（兼容别名 `minio`）、`gcs`、`azblob`（别名 `azure`）、`oss`（阿里云）与 `cos`（腾讯云）。配合 `credential_mode: ambient`（别名 `iam`、`workload_identity`、`managed_identity`），可直接使用 AWS IRSA / IMDSv2、GCP Workload Identity、Azure Managed Identity、阿里云 RRSA 与腾讯云 CAM 角色，无需在容器内挂载静态密钥文件：

```yaml
object_stores:
  cloud_archive:
    service: gcs # 或 s3 / azblob / oss / cos
    bucket: prod-zerometrics
    root: archive
    credential_mode: ambient
```

### 企业级 OIDC/JWKS 鉴权与零绕过标签级 RBAC

设置 `auth.mode: oidc` 即可接入 Keycloak、Okta、Dex、Auth0 或企业 IdP 的非对称 JWKS（`RS256/384/512`、`ES256/384`、`EdDSA`，严格拒绝 `alg: none` 与对称 HMAC 混淆攻击，内置未知 `kid` 限流与轮换缓存），并按角色定义强制标签作用域（同角色内 AND、跨角色 OR、默认 fail-closed）：

```yaml
auth:
  mode: oidc
  issuer: https://idp.example.com
  audience: zerometrics
  jwks_url: https://idp.example.com/.well-known/jwks.json
  roles_claim: realm_access.roles
  rbac_roles:
    team_a_ro:
      actions: [read]
      label_selectors:
        - 'namespace="team-a"'
        - 'service=~"pay-.*"'
```

标签约束在查询解析阶段注入 PromQL AST（位于 `RangeCache` 与 `ShiftPrefix` 滑动缓存查表/写入之前，通过规范化域隔离 `rbac_scope_hash` 杜绝跨角色缓存串读），并同步覆盖 `/api/v1/query`、`/api/v1/query_range`、`/api/v1/series`、`/api/v1/labels`、`/api/v1/label/{name}/values`、`/api/v1/metadata`、`/api/v1/query_exemplars`、`/api/v1/read`（Remote Read）以及带标签约束的 Remote Write/OTLP 写入路径；同时对所有不可按标签过滤的租户/平台管理端点（如 `status/tsdb`、`status/config`、`/-/reload`、`admin/cluster/scale`）严格拒绝标签受限主体（HTTP `403`）。角色配置与 JWKS 设置支持通过 `POST /-/reload` 或 `SIGHUP` 热更新。
