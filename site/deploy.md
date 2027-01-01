---
description: ZeroMetrics 0.7.0 生产部署与打包方案：一键脚本、Debian .deb、RHEL .rpm、便携 .tar.gz、Docker Compose、Kubernetes Helm v3 Chart、Homebrew 及 Linux io_uring 运维调优。
---

# 部署与打包方案

ZeroMetrics 0.7.0 提供面向不同基础设施环境的完整分发与运维方案，全部发行产物附带 `SHA256SUMS` 校验，覆盖单机部署、systemd 服务托管、容器编排与 Kubernetes 高可用集群。

| 方案 | 适用场景 | 产物 / 源码路径 | 自动配置 systemd / 编排 |
| --- | --- | --- | --- |
| [一键脚本安装](#install-script) | 裸机、虚机、离线内网快速部署 | `scripts/install.sh` | 支持 `--systemd` |
| [Debian / Ubuntu `.deb`](#deb) | Ubuntu / Debian 生产主机 | `zerometrics_0.7.0_{amd64,arm64}.deb` | 内置 systemd + `conffiles` |
| [RHEL / Rocky / Fedora `.rpm`](#rpm) | RHEL 8/9、Rocky、Alma、Fedora | `zerometrics-0.7.0-1.{x86_64,aarch64}.rpm` | 内置 systemd + `noreplace` |
| [便携二进制包 `.tar.gz`](#tarball) | 任意 Linux 发行版、自定义目录 | `zerometrics-0.7.0-linux-{x86_64,aarch64}.tar.gz` | 附带单元模板与示例配置 |
| [Docker & Docker Compose](#docker) | 本地联动 Grafana、3 节点集群演练 | `deploy/docker/` | 单机含 Grafana + 3 节点 HA |
| [Kubernetes Helm v3 Chart](#helm) | K8s 生产单机 / 集群部署 | `deploy/helm/zerometrics` / `zerometrics-0.7.0.tgz` | StatefulSet / ServiceMonitor / PDB / NetworkPolicy |
| [Homebrew & 本地多架构打包](#homebrew) | Linuxbrew 与离线自建发行包 | `packaging/homebrew/zerometrics.rb` / `Makefile` | `make pkg-all` / `make pkg-helm` |

所有标准发行包均内置全部 **6 个组件**：统一二进制 `zerometrics`、专用集群角色二进制 `zm-storage`、`zm-insert`、`zm-select`、`zm-ops`，以及数据迁移工具 `zmmigrate`。

## 1. 一键脚本安装 {#install-script}

POSIX `sh` 脚本 `scripts/install.sh` 会自动探测操作系统架构（`x86_64` / `aarch64`）、下载指定版本发行包并强制校验 SHA-256 摘要后再安装。

```bash
# 安装最新版本到 /usr/local/bin
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh

# 安装固定版本 v0.7.0 并自动配置 systemd 服务、默认配置与 zerometrics 系统用户
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.7.0 --systemd
```

### 常用参数

| 参数 | 说明 |
| --- | --- |
| `--version <v0.7.0\|latest>` | 指定发行版本，默认 `latest`（自动通过 GitHub Release 解析） |
| `--dir <install_dir>` | 自定义二进制安装目录，默认 `/usr/local/bin` |
| `--systemd` | 安装 systemd unit、`/etc/zerometrics/zerometrics.yaml`、`/etc/default/zerometrics`，并创建 `zerometrics` 用户与 `/var/lib/zerometrics` |
| `--role <standalone\|storage\|insert\|select>` | 与 `--systemd` 配合选择安装单机或集群专用角色服务 |
| `--from-tar <local.tar.gz>` | **离线 / 内网安装**：直接从本地 `.tar.gz` 发行包安装，无需访问公网 |
| `--dry-run` | 仅打印执行计划，不改动文件系统 |
| `--uninstall` | 清理已安装的二进制与可选 systemd 单元（默认保留数据目录） |

离线内网安装与卸载示例：

```bash
# 离线安装（空气隔离环境）
sudo sh scripts/install.sh --from-tar ./zerometrics-0.7.0-linux-$(uname -m).tar.gz --systemd

# 仅安装集群存储角色
sudo sh scripts/install.sh --version v0.7.0 --systemd --role storage

# 卸载
sudo sh scripts/install.sh --uninstall
```

## 2. Debian / Ubuntu `.deb` 安装 {#deb}

从 [GitHub Releases v0.7.0](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0) 下载对应架构的 `.deb` 包（`amd64` 或 `arm64`）：

```bash
ARCH=$(dpkg --print-architecture)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$URL/zerometrics_0.7.0_${ARCH}.deb"
curl -fLsS -O "$URL/zerometrics_0.7.0_${ARCH}.deb.sha256"
sha256sum --check "zerometrics_0.7.0_${ARCH}.deb.sha256"

sudo dpkg -i "zerometrics_0.7.0_${ARCH}.deb"
```

### 包内标准路径与 systemd 托管

- **二进制路径**：`/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zmmigrate}`
- **配置文件（标记为 `conffiles`，升级不覆盖本地修改）**：
  - `/etc/zerometrics/zerometrics.yaml`（默认 `data_dir: /var/lib/zerometrics`、`http_addr: 0.0.0.0:8428`、`grpc_addr: 0.0.0.0:4317`、`wal: sync`、`io_engine: auto`、`verify_segments: footer_and_index`、`segment_compression: auto`、`query_block_cache_mib: 2048`）
  - `/etc/default/zerometrics`（默认 `ZM_IO_ENGINE=auto`、`TOKIO_WORKER_THREADS=`、`RUST_LOG=info`）
- **systemd 单元**：`/lib/systemd/system/zerometrics.service` 及集群角色单元 `zerometrics-{storage,insert,select}.service`，均内置 `User=zerometrics`、`LimitNOFILE=1048576`、`LimitMEMLOCK=infinity`、`ProtectSystem=strict` 与 `ReadWritePaths=/var/lib/zerometrics /var/log/zerometrics`。
- **数据与日志目录**：`postinst` 自动幂等创建系统用户/组 `zerometrics` 与 `/var/lib/zerometrics`、`/var/log/zerometrics`。

```bash
# 编辑配置与租户鉴权后校验并启动
sudo -u zerometrics /usr/bin/zerometrics --config /etc/zerometrics/zerometrics.yaml --check-config
sudo systemctl enable --now zerometrics
sudo systemctl status zerometrics
sudo journalctl -u zerometrics -f
```

## 3. RHEL / Rocky / Alma / Fedora `.rpm` 安装 {#rpm}

提供标准 RPM v4 二进制包（`x86_64` 与 `aarch64`），同时在仓库内维护 `packaging/rpm/zerometrics.spec` 与 `packaging/nfpm.yaml` 以便接入内部发行流水线。

```bash
ARCH=$(uname -m)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$URL/zerometrics-0.7.0-1.${ARCH}.rpm"
curl -fLsS -O "$URL/zerometrics-0.7.0-1.${ARCH}.rpm.sha256"
sha256sum --check "zerometrics-0.7.0-1.${ARCH}.rpm.sha256"

# 使用 dnf（RHEL 8/9 / Rocky / Alma / Fedora）或 rpm 安装
sudo dnf install -y "./zerometrics-0.7.0-1.${ARCH}.rpm"
# 或：sudo rpm -ivh "./zerometrics-0.7.0-1.${ARCH}.rpm"
```

安装路径与 `.deb` 保持一致（systemd 单元位于 `/usr/lib/systemd/system/zerometrics*.service`，`/etc/zerometrics/zerometrics.yaml` 与 `/etc/default/zerometrics` 标记为 `config(noreplace)`），启动与排查同样使用 `systemctl enable --now zerometrics`。

## 4. 通用便携二进制包 `.tar.gz` + `SHA256SUMS` {#tarball}

适合不依赖系统包管理器或需要多版本并存的环境：

```bash
PKG="zerometrics-0.7.0-linux-$(uname -m)"
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$URL/$PKG.tar.gz"
curl -fLsS -O "$URL/$PKG.tar.gz.sha256"
sha256sum --check "$PKG.tar.gz.sha256"
tar xzf "$PKG.tar.gz"
cd "$PKG"
sha256sum --check --quiet SHA256SUMS
```

解压目录包含：
- 根目录下全部 6 个可执行文件：`zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`、`zmmigrate`
- `packaging/systemd/` 下的全部 systemd 服务模板与默认配置
- `examples/`、`scripts/`、`docs/` 与 `third-party/` 许可声明

## 5. Docker 与 Docker Compose {#docker}

仓库 `deploy/docker/` 提供完整的容器构建与一键编排文件：

- **`deploy/docker/Dockerfile`**：多阶段源码构建（`debian:bookworm-slim` 精简运行时、非 root `zerometrics` 用户、`HEALTHCHECK /-/healthy`、`EXPOSE 8428 4317`、`VOLUME /var/lib/zerometrics`）。
- **`deploy/docker/Dockerfile.release`**：直接打包预构建多架构发行包，适用于 CI 与内网秒级出镜像。
- **`deploy/docker/docker-compose.yml`**：单机 ZeroMetrics + 预置数据源（`deploy/docker/grafana-datasource.yaml`）的 Grafana 一键栈。
- **`deploy/docker/docker-compose.cluster.yml`**：3 存储节点 + `zm-insert` + `zm-select` 的 Shared Nothing 高可用本地集群（附 `deploy/docker/cluster.yaml`）。

```bash
# 单机 ZeroMetrics + Grafana（含预设 Prometheus 数据源）
docker compose -f deploy/docker/docker-compose.yml up -d

# 3 节点高可用集群（3 storage + insert + select）
docker compose -f deploy/docker/docker-compose.cluster.yml up -d
```

::: tip 容器中启用原生 Linux `io_uring`
`docker-compose.yml` 已配置 `ulimits.memlock` 为无限制（`soft: -1`, `hard: -1`）及 `ulimits.nofile: 1048576`：

```yaml
ulimits:
  memlock:
    soft: -1
    hard: -1
  nofile:
    soft: 1048576
    hard: 1048576
```

如果宿主机默认 Docker seccomp 策略屏蔽了 `io_uring_setup` / `io_uring_enter` 系统调用，可通过自定义 seccomp profile 放行 `io_uring_*` 以获取原生 `io_uring` 加速；未放行时，默认的 `io_engine: auto` 会在启动探测后自动、无损回退到 POSIX I/O 路径。
:::

## 6. Kubernetes Helm v3 Chart {#helm}

Helm v3 Chart 源码位于 `deploy/helm/zerometrics`，每次 Release 同时发布打包好的归档 `zerometrics-0.7.0.tgz`。

内置模板涵盖：`StatefulSet`、`Service`、`Headless Service`、`ConfigMap`、`ServiceAccount`、可选 Prometheus Operator `ServiceMonitor`、`PodDisruptionBudget` 与 `NetworkPolicy`。

```bash
# 单机模式安装（默认持久化 PVC + io_engine=auto）
helm upgrade --install zm deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=standalone \
  --set persistence.size=100Gi \
  --set serviceMonitor.enabled=true

# 3 节点 Shared Nothing 集群模式 + PDB + NetworkPolicy
helm upgrade --install zm-cluster deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=cluster \
  --set serviceMonitor.enabled=true \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true
```

核心 `values.yaml` 调优项：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `mode` | `standalone` | 支持 `standalone` 或 `cluster`（3 节点高可用拓扑） |
| `ioEngine` | `auto` | `auto` / `uring` / `posix`（启用 `io_uring` 时需节点内核与容器 seccomp 允许） |
| `wal` | `sync` | `sync`（强同步落盘）或 `async` |
| `segmentCompression` | `auto` | `auto`（L0 LZ4 + L1+ Zstd）、`lz4` 或 `zstd` |
| `verifySegments` | `footer_and_index` | `footer_and_index`（快速冷重启校验）或 `full`（全页校验） |
| `queryBlockCacheMib` | `2048` | 实例共享数据页缓存上限（MiB） |
| `serviceMonitor.enabled` | `false` | 开启后自动向 Prometheus Operator 注册 `/metrics` 抓取 |
| `podDisruptionBudget.enabled` | `true` | 集群滚升与节点维护期间保护最小可用副本数 |
| `networkPolicy.enabled` | `false` | 限制仅允许授权命名空间与采集端访问 `8428` / `4317` |

## 7. Homebrew Formula 与 `Makefile` 本地多架构打包 {#homebrew}

### Homebrew（Linux ARM64 / AMD64）

```bash
brew install --formula packaging/homebrew/zerometrics.rb
zerometrics --version
```

### 从源码本地打包（需在 Linux / OrbStack Linux 内执行）

仓库 `Makefile` 与 `scripts/package.py` 支持一键构建全部 5 个 Rust 二进制并生成 `.tar.gz`、`.deb`、`.rpm` 与 Helm Chart：

```bash
make tools            # 下载并校验固定版本 Zerolang
make build-all        # 构建 zerometrics / zm-storage / zm-insert / zm-select / zm-ops
make pkg-tar          # 生成 .tar.gz + .sha256
make pkg-deb          # 生成 Debian/Ubuntu .deb + .sha256
make pkg-rpm          # 生成 RHEL/Rocky .rpm + .sha256
make pkg-helm         # 打包 zerometrics-0.7.0.tgz
make pkg-all          # 一次生成全部系统发行包（也可运行 python3 scripts/package.py --format all）
make cross-pkg-all    # 跨架构打包
make docker-build     # 本地构建生产容器镜像
```

## 8. Linux `io_uring` 运维调优与监控 {#io-uring-ops}

### 引擎选择与优先级

ZeroMetrics 0.7.0 按以下优先级决定 I/O 引擎：

1. 命令行参数：`--io-engine auto|uring|posix`（同时兼容别名 `io_uring`、`io-uring`）
2. 环境变量：`ZM_IO_ENGINE=auto|uring|posix`（在 `/etc/default/zerometrics` 中配置）
3. 配置文件：`io_engine: auto`（默认，Linux 内核支持且未受限则启用 `io_uring`，否则自动回退 POSIX；显式设为 `uring` 时若探测失败会报错退出，便于严格基线验收）

### 生产推荐系统参数

- **systemd 单元**：保持 `LimitMEMLOCK=infinity` 与 `LimitNOFILE=1048576`（`.deb`/`.rpm`/`install.sh --systemd` 已默认配置）。
- **冷重启与压缩权衡**：
  - `--verify-segments footer_and_index`（默认）在冷启时校验段脚与索引摘要，可在 100–135 ms 级完成就绪；磁盘巡检或高敏场景可改为 `--verify-segments full`。
  - `--segment-compression auto`（默认）对热段 L0 使用 LZ4 保证低写入延迟，压实至 L1+ 自动切换并行 Zstd 压低长期占盘；也可显式设为 `lz4` 或 `zstd`。

### `/metrics` `io_uring` 核心监控指标

| 指标名 | 类型 | 运维含义与健康基线 |
| --- | --- | --- |
| `zerometrics_io_uring_enabled` | Gauge | `1` 表示当前进程激活了原生 `io_uring`，`0` 表示处于 POSIX 路径 |
| `zerometrics_io_uring_submissions_total` | Counter | 提交到提交队列（SQ）的异步操作总数 |
| `zerometrics_io_uring_enters_total` | Counter | `io_uring_enter` 系统调用次数；比值 `submissions / enters` 反映批合并效率（实测冷查 2.6×–4.0×） |
| `zerometrics_io_uring_read_ops_total` / `_read_bytes_total` | Counter | 经由 `io_uring` 完成的异步读次数与字节数 |
| `zerometrics_io_uring_write_ops_total` / `_write_bytes_total` | Counter | 经由 `io_uring` 完成的异步写次数与字节数 |
| `zerometrics_io_uring_fsync_ops_total` | Counter | 经由 `io_uring` 执行的 `fdatasync` / 链式同步次数 |
| `zerometrics_io_uring_fadvise_ops_total` | Counter | 经由 `io_uring` 下发的 `WILLNEED` 预取提示次数 |
| `zerometrics_io_uring_fallbacks_total` | Counter | 运行期异常回退 POSIX 的次数；健康生产环境应恒为 **`0`**，非零建议排查内核版本、seccomp 或 `RLIMIT_MEMLOCK` |

更多单机配置与恢复细则见[单机配置与运维](./docs/operations.md)，集群部署与扩缩容见[集群部署与恢复](./docs/cluster.md)。
