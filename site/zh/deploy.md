---
description: ZeroMetrics 0.8.1 + ZeroAgent 0.8.1 生产部署与打包方案：一键脚本、.deb/.rpm、Docker Compose、Helm v3 Chart、Kubernetes Operator（在线弹性扩缩容 + spec.agent）、多云无密 IAM、OIDC+RBAC 与热重载。
---

# 部署、打包与 Kubernetes Operator

**ZeroMetrics 0.8.1 + ZeroAgent 0.8.1**（采用 [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE) 开源协议）提供覆盖裸机、Linux 软件包、容器编排与 Kubernetes 原生 Operator 的完整生产分发体系，所有发行产物附带 `SHA256SUMS` 校验。

| 方案 | 适用场景 | 产物 / 源码路径 | 自动托管 / 编排亮点 |
| --- | --- | --- | --- |
| [一键脚本安装](#install-script) | 裸机、虚机、离线内网快速部署 | `scripts/install.sh` | 支持 `--systemd` 与 `--from-tar` 离线安装 |
| [Debian / Ubuntu `.deb`](#deb) | Ubuntu / Debian 生产主机 | `zerometrics_0.8.1_{amd64,arm64}.deb`<br>`zeroagent_0.8.1_{amd64,arm64}.deb` | 内置加固 systemd + `conffiles` 升级保配置 |
| [RHEL / Rocky / Fedora `.rpm`](#rpm) | RHEL 8/9、Rocky、Alma、Fedora | `zerometrics-0.8.1-1.{x86_64,aarch64}.rpm`<br>`zeroagent-0.8.1-1.{x86_64,aarch64}.rpm` | 内置加固 systemd + `config(noreplace)` |
| [便携二进制包 `.tar.gz`](#tarball) | 任意 Linux 发行版、多版本并存 | `zerometrics-0.8.1-linux-{x86_64,aarch64}.tar.gz` | 含全部 7 组件 + 单元模板 + 示例配置 |
| [Docker & Docker Compose](#docker) | 本地联动 Grafana / ZeroAgent / 3 节点 HA | `deploy/docker/` | 单机含 Grafana、ZeroAgent 全栈、3 节点集群 |
| [Kubernetes Helm v3 Charts](#helm) | K8s 单机 / 集群 / 独立 ZeroAgent 采集层 | `deploy/helm/zerometrics`<br>`deploy/helm/zeroagent` | StatefulSet / DaemonSet / Deployment / RBAC / PDB / ServiceMonitor |
| [**Kubernetes Operator (`zm-operator`)**](#operator) | K8s 自动化集群、安全在线弹性扩缩容、零重启热更新 | `deploy/operator/`（`ZeroMetricsCluster` CRD） | 纯 Go 零外部依赖；先疏散后缩容 RF3 重分片 + `spec.agent` |
| [Homebrew & 本地多架构打包](#homebrew) | Linuxbrew 与离线自建发行包 | `packaging/homebrew/zerometrics.rb` / `Makefile` | `make pkg-all` / `make pkg-helm` / `nfpm-zeroagent.yaml` |

标准发行包内置全部 **7 个组件**：`zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`、`zmmigrate` 以及轻量独立采集代理 **`zeroagent`**（`11.52 MiB`，亦可单独安装独立 `zeroagent` `.deb`/`.rpm` 或容器镜像）。

## 1. 一键脚本安装 {#install-script}

POSIX `sh` 脚本 `scripts/install.sh` 自动探测主机架构（`x86_64` / `aarch64`）、下载指定版本并强制校验 SHA-256 摘要后再安装：

```bash
# 安装最新版本到 /usr/local/bin
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh

# 安装固定版本 v0.8.1 并自动配置 systemd 服务、默认配置与 zerometrics 系统用户
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.1 --systemd
```

常用参数：`--version <v0.8.1|latest>`、`--dir <install_dir>`、`--systemd`、`--role <standalone|storage|insert|select>`、`--from-tar <local.tar.gz>`（离线空气隔离安装）、`--dry-run`、`--uninstall`。

```bash
# 离线内网安装
sudo sh scripts/install.sh --from-tar ./zerometrics-0.8.1-linux-$(uname -m).tar.gz --systemd

# 仅安装集群存储角色
sudo sh scripts/install.sh --version v0.8.1 --systemd --role storage
```

## 2. Debian / Ubuntu `.deb` 安装（TSDB 与独立 ZeroAgent） {#deb}

从 [GitHub Releases v0.8.1](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.1) 下载对应架构的 `.deb` 包（`amd64` 或 `arm64`）：

```bash
ARCH=$(dpkg --print-architecture)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1"

# 1. ZeroMetrics 0.8.1 完整套包
curl -fLsS -O "$URL/zerometrics_0.8.1_${ARCH}.deb"
curl -fLsS -O "$URL/zerometrics_0.8.1_${ARCH}.deb.sha256"
sha256sum --check "zerometrics_0.8.1_${ARCH}.deb.sha256"
sudo dpkg -i "zerometrics_0.8.1_${ARCH}.deb"

# 2. 轻量独立 ZeroAgent 0.8.1 采集代理包（边缘/业务主机按需单独安装）
curl -fLsS -O "$URL/zeroagent_0.8.1_${ARCH}.deb"
curl -fLsS -O "$URL/zeroagent_0.8.1_${ARCH}.deb.sha256"
sha256sum --check "zeroagent_0.8.1_${ARCH}.deb.sha256"
sudo dpkg -i "zeroagent_0.8.1_${ARCH}.deb"
```

### 包内标准路径与 systemd 托管

- **ZeroMetrics 路径**：`/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zmmigrate}`、`/etc/zerometrics/zerometrics.yaml`（`conffiles`）、`/etc/default/zerometrics`、`/lib/systemd/system/zerometrics{,-storage,-insert,-select}.service`、`/var/lib/zerometrics`。
- **ZeroAgent 路径**：`/usr/bin/zeroagent`、`/etc/zeroagent/zeroagent.yaml`（`conffiles`）、`/etc/default/zeroagent`、`/lib/systemd/system/zeroagent.service`、`/var/lib/zeroagent/spool`。
- 全部 systemd 单元默认以非 root `User=zerometrics` 运行，内置 `LimitNOFILE=1048576`、`LimitMEMLOCK=infinity`、`ProtectSystem=strict` 与 `ExecReload=/bin/kill -HUP $MAINPID`（支持零停机热重载）。

```bash
sudo -u zerometrics /usr/bin/zerometrics --config /etc/zerometrics/zerometrics.yaml --check-config
sudo systemctl enable --now zerometrics
sudo systemctl reload zerometrics        # 触发 SIGHUP 原子配置热重载

# 管理 ZeroAgent
sudo -u zerometrics /usr/bin/zeroagent --config /etc/zeroagent/zeroagent.yaml --check-config
sudo systemctl enable --now zeroagent
sudo systemctl reload zeroagent
```

## 3. RHEL / Rocky / Alma / Fedora `.rpm` 安装 {#rpm}

提供标准 RPM v4 包（`x86_64` 与 `aarch64`），同时维护 `packaging/rpm/zerometrics.spec`、`packaging/nfpm.yaml` 与 `packaging/nfpm-zeroagent.yaml`：

```bash
ARCH=$(uname -m)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1"

curl -fLsS -O "$URL/zerometrics-0.8.1-1.${ARCH}.rpm"
curl -fLsS -O "$URL/zerometrics-0.8.1-1.${ARCH}.rpm.sha256"
sha256sum --check "zerometrics-0.8.1-1.${ARCH}.rpm.sha256"
sudo dnf install -y "./zerometrics-0.8.1-1.${ARCH}.rpm"

# 独立 ZeroAgent RPM 包
curl -fLsS -O "$URL/zeroagent-0.8.1-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.1-1.${ARCH}.rpm"
```

## 4. 通用便携二进制包 `.tar.gz` + `SHA256SUMS` {#tarball}

```bash
PKG="zerometrics-0.8.1-linux-$(uname -m)"
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1"
curl -fLsS -O "$URL/$PKG.tar.gz"
curl -fLsS -O "$URL/$PKG.tar.gz.sha256"
sha256sum --check "$PKG.tar.gz.sha256"
tar xzf "$PKG.tar.gz"
cd "$PKG"
sha256sum --check --quiet SHA256SUMS
```

解压目录包含全部 7 个可执行文件（`zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`、`zeroagent`、`zmmigrate`）、`packaging/systemd/` 模板、`examples/`、`scripts/` 与 `docs/`。

## 5. Docker 与 Docker Compose {#docker}

仓库 `deploy/docker/` 提供覆盖单机、采集全栈与 3 节点高可用集群的容器文件（全部声明 `Apache-2.0` OCI License Label，非 root 用户运行）：

- **`deploy/docker/Dockerfile` & `Dockerfile.release`**：ZeroMetrics 生产镜像（`EXPOSE 8428 4317`，`HEALTHCHECK /-/healthy`）。
- **`deploy/docker/Dockerfile.zeroagent`**：精简独立 ZeroAgent 镜像（仅编译 `--bin zeroagent`，非 root UID `10001`）。
- **`deploy/docker/docker-compose.yml`**：单机 ZeroMetrics + 预置数据源的 Grafana。
- **`deploy/docker/docker-compose.agent.yml`**：ZeroMetrics 0.8.1 + ZeroAgent 0.8.1（RW v2 Zstd + 持久化 `ZMSPOOL1` 卷）端到端验证栈。
- **`deploy/docker/docker-compose.cluster.yml`**：3 存储节点 + `zm-insert` + `zm-select` 的 Shared Nothing 高可用本地集群。

```bash
# 单机 ZeroMetrics + Grafana
docker compose -f deploy/docker/docker-compose.yml up -d

# ZeroMetrics + ZeroAgent 采集栈（Web UI :8428，ZeroAgent :8429）
docker compose -f deploy/docker/docker-compose.agent.yml up -d

# 3 节点 HA 集群
docker compose -f deploy/docker/docker-compose.cluster.yml up -d
```

::: tip 容器中启用原生 Linux `io_uring`
Compose 模板已配置 `ulimits.memlock: -1` 与 `nofile: 1048576`。若宿主机默认 Docker seccomp 策略屏蔽 `io_uring_*` 系统调用，可通过自定义 seccomp profile 放行；未放行时，默认 `io_engine: auto` 会自动无损回退至 POSIX I/O 路径。
:::

## 6. Kubernetes Helm v3 Charts（`zerometrics` 与 `zeroagent`） {#helm}

### A. ZeroMetrics TSDB Chart（`deploy/helm/zerometrics`）

```bash
# 单机模式（持久化 PVC + io_engine=auto + 内置 Web UI）
helm upgrade --install zm deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=standalone \
  --set persistence.size=100Gi \
  --set serviceMonitor.enabled=true

# 3 节点 Shared Nothing 集群 + PDB + NetworkPolicy
helm upgrade --install zm-cluster deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=cluster \
  --set serviceMonitor.enabled=true \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true
```

### B. ZeroAgent 0.8.1 Chart（`deploy/helm/zeroagent`）

原生支持 **3 种部署模式**（`statefulset` / `daemonset` / `deployment`）、最小权限只读 Kubernetes SD `ClusterRole`、自动注入 `POD_NAME` 实现零配置一致性哈希分片，以及可选 OTLP/gRPC `:4317`：

```bash
# 模式 1：StatefulSet 一致性哈希抓取分片 + PVC 持久化 ZMSPOOL1（推荐大规模抓取）
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset \
  --set replicas=3 \
  --set otlpGrpc.enabled=true \
  --set persistence.size=20Gi

# 模式 2：DaemonSet 每节点本地采集（自动注入 NODE_NAME）
helm upgrade --install zeroagent-node deploy/helm/zeroagent \
  --namespace observability --set mode=daemonset

# 模式 3：Deployment 无状态多协议 Push 汇聚网关
helm upgrade --install zeroagent-push deploy/helm/zeroagent \
  --namespace observability --set mode=deployment --set replicas=2 --set otlpGrpc.enabled=true
```

## 7. Kubernetes Operator（`zm-operator`）与在线自动重分片 {#operator}

`deploy/operator/` 提供零第三方 Go 依赖的生产级 Kubernetes Operator（CRD `ZeroMetricsCluster`，`zerometrics.io/v1alpha1`，简称 `zmc`），统一编排 TSDB 集群与 `spec.agent` 采集层：

```bash
# 1. 安装 CRD、最小权限 RBAC 与 Operator 控制器
kubectl apply -f deploy/operator/config/crd/zerometrics.io_zerometricsclusters.yaml
kubectl apply -f deploy/operator/config/rbac/rbac.yaml
kubectl apply -f deploy/operator/config/manager/deployment.yaml

# 2. 部署一体化 ZeroMetricsCluster（含 3 节点存储 + insert/select + spec.agent）
kubectl create namespace observability --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml
kubectl -n observability get zmc
```

### Operator 核心自动化保障

- **安全在线扩缩容门控（RF3 最小迁移重分片）**：
  - **扩容（Scale-Out）**：先扩展 `<name>-storage` StatefulSet 并等待新 Pod `Ready`，随后调用 `POST /api/v1/admin/cluster/scale`（`{"action":"add","nodes":[...]}`）执行加权 Rendezvous 哈希最小迁移重平衡（`N → N+1` 仅迁移约 `1/(N+1)` 副本），轮询 `GET /api/v1/status/cluster` 直到 `reshard.phase == "completed"`。
  - **缩容（Scale-In，默认 `drainBeforeShrink: true`）**：绝不在数据疏散前缩减 StatefulSet——先调用 `POST /api/v1/admin/cluster/scale`（`{"action":"remove","nodes":[...]}`）并全程轮询迁移阶段（`planning → staging_overlap → migrating → verifying → cutting_over → cleaning_up → completed`），确认完成无损疏散后才安全缩容 Pod，失败时自动保持副本数并标记 `Degraded`。
- **原生托管 `spec.agent`**：声明 `spec.agent.enabled: true` 即可自动创建 `<cluster>-agent` StatefulSet、PVC 磁盘缓冲与 ConfigMap，自动绑定 `http://<cluster>-insert:8428/api/v1/write`（RW v2 + Zstd）并注入 `POD_NAME` 自动分片。
- **零重启配置热更新**：默认开启 `spec.hotReload.enabled: true` 时，修改基数限流、Exemplars、OIDC/RBAC、对象存储或 `spec.agent` 规则不会触发 Pod 滚动重启，而是由 Operator 直接向就绪 Pod 发送 `POST /-/reload`。

## 8. v0.8.1 企业级生产运维特性 {#enterprise-ops}

### 内置零 CDN Web UI 与零停机热重载（`SIGHUP` / `/-/reload`）
- 单机（`:8428`）与 `zm-select`（`:8429`）原生嵌入零外部依赖 Web UI（`/`、`/ui/`），覆盖 PromQL 探索、Exemplars 检索、TSDB/基数排行与配置脱敏检查。
- 向进程发送 `SIGHUP` 或调用 `POST /-/reload`（空请求体从磁盘重载，或携带局部 JSON/YAML 补丁）严格执行**先全量校验、后原子切换**，可无中断热更新 `log_level`、`cardinality`、`exemplars`、OIDC/JWKS/RBAC 与慢查询阈值。

### Exemplars 与细粒度基数限流器
- 支持在 RW v1/v2 与 OTLP 中持久化 Exemplars（`exemplars.bin`，`ZMEX0001`），受 `exemplars.mode: store|drop|reject` 控制。
- `cardinality` 支持 `max_series_per_metric`、`max_values_per_label`、`max_label_names_per_series`、`max_label_value_len` 及按指标/标签精细覆写，超限序列独立拒绝绝不波及健康指标。

### 多云无密 Ambient IAM 与 OIDC/JWKS 标签级 RBAC
- `object_stores.<name>.service` 统一支持 `fs`、`s3`（`minio`）、`gcs`、`azblob`（`azure`）、`oss`（阿里云）与 `cos`（腾讯云），配合 `credential_mode: ambient` 原生使用 AWS IRSA/IMDSv2、GCP Workload Identity、Azure Managed Identity、阿里云 RRSA 与腾讯云 CAM 角色，零静态密钥挂载。
- `auth.mode: oidc` 支持企业 IdP 非对称 JWKS（`RS/ES/EdDSA`）与 AST 零绕过标签级 RBAC，详见[多云无密 IAM 与 OIDC RBAC](./docs/tenancy.md)。

### 永久存储向后兼容（v0.7.0+ 起）
- ZeroMetrics 0.8.1 对所有 `>= v0.7.0` 持久化存储产物（`ZMSEG007` `MINI` & `MIN2`、`ZMPS0003`、`MANIFEST`、`wal-*.log`、`latest-*.idx`、`exemplars.bin`）提供 0-ULP 双读兼容与后台压实无感升级。详见[v0.7.0+ 存储兼容与滚动升级](./docs/upgrade.md)。

## 9. Homebrew、本地多架构打包与 Linux `io_uring` 调优 {#homebrew}

```bash
# Homebrew（Linux ARM64 / AMD64）
brew install --formula packaging/homebrew/zerometrics.rb

# 从源码本地打包（需在 Linux / OrbStack Linux 内执行）
make tools
make build-all
make pkg-all          # 生成 .tar.gz / .deb / .rpm + .sha256
make pkg-helm         # 打包 zerometrics-0.8.1.tgz
```

### Linux `io_uring` 引擎优先级与监控

ZeroMetrics 与 ZeroAgent 均按 CLI（`--io-engine auto|uring|posix`）> 环境变量（`ZM_IO_ENGINE`）> 配置文件（`io_engine: auto`）的优先级探测原生 Linux `io_uring`。生产环境建议保持 systemd 的 `LimitMEMLOCK=infinity`、`LimitNOFILE=1048576`、`--verify-segments footer_and_index` 与 `--segment-compression auto`，并重点告警 `zerometrics_io_uring_fallbacks_total`（健康环境应恒为 `0`）。

更多细节见[单机配置与运维](./docs/operations.md)、[集群部署与恢复](./docs/cluster.md)与 [ZeroAgent 运维手册](./docs/zeroagent.md)。
