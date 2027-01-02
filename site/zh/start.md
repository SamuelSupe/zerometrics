---
description: 通过一键脚本、.deb/.rpm、Docker 或便携发行包快速安装并启动 ZeroMetrics 0.8.2 + ZeroAgent 0.8.2，体验内置 Web UI、热重载与第一条 PromQL 查询。
---

# 快速开始

在几分钟内启动 **ZeroMetrics 0.8.2** 单机实例，用租户 `101` 执行第一条 PromQL 查询，打开内置零 CDN Web UI，并可选联动 **ZeroAgent 0.8.2** 边缘采集代理。

## 选择安装方式

面向生产服务器或容器环境，可直接选用以下开箱即用的分发形态（完整 systemd、Helm v3 Chart 与 Kubernetes Operator 指南见[部署、打包与 K8s Operator](./deploy.md)）：

::: code-group

```bash [一键脚本（推荐）]
# 下载 v0.8.2、自动校验 SHA-256 并安装到 /usr/local/bin（追加 --systemd 可自动托管服务）
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.2
```

```bash [Debian / Ubuntu (.deb)]
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zerometrics_0.8.2_${ARCH}.deb"
sudo dpkg -i "zerometrics_0.8.2_${ARCH}.deb"
# 如需独立部署轻量 ZeroAgent 采集节点（11.52 MiB）：
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zeroagent_0.8.2_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.2_${ARCH}.deb"
```

```bash [RHEL / Rocky (.rpm)]
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zerometrics-0.8.2-1.${ARCH}.rpm"
sudo dnf install -y "./zerometrics-0.8.2-1.${ARCH}.rpm"
```

```bash [Docker Compose]
# 单机 ZeroMetrics 0.8.2 + 预置数据源的 Grafana
docker compose -f deploy/docker/docker-compose.yml up -d

# 或一键启动 ZeroMetrics 0.8.2 + ZeroAgent 0.8.2（RW v2 Zstd + ZMSPOOL1 持久化缓冲）
docker compose -f deploy/docker/docker-compose.agent.yml up -d
```

:::

下文以**便携 `.tar.gz` 发行包**（无需 root 权限）为例，完整演示本地单机演练流程。

## 1. 下载并校验 v0.8.2 发行包

在 Linux（或 **OrbStack Linux**）中打开一个空目录，准备好 `curl`、`tar`、`sha256sum` 和 Python 3。以下命令根据 `uname -m` 自动选择 [v0.8.2 发行包](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.2)，支持 `aarch64` 和 `x86_64`，包内含 `zerometrics`、`zm-storage`、`zm-insert`、`zm-select`、`zm-ops`、`zeroagent` 与 `zmmigrate`。

```bash
pkg="zerometrics-0.8.2-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2"
curl -fLsS -O "$url/$pkg.tar.gz" &&
curl -fLsS -O "$url/$pkg.tar.gz.sha256" &&
sha256sum --check "$pkg.tar.gz.sha256" &&
tar xzf "$pkg.tar.gz" &&
cd "$pkg" &&
sha256sum --check --quiet SHA256SUMS &&
bin=./zerometrics
```

确认压缩包校验输出 `OK`，且包内 `SHA256SUMS` 校验没有报错，再继续操作。保留这个终端，后面会用到 `$bin`。

::: details 可选 · 从源码构建（需在 Linux / OrbStack Linux 中执行）
如果要修改源码或本地打包，可跳过下载步骤。准备 Git、Rust 1.95+（含 Cargo）、GNU Make、C 编译工具链、`protoc`、Python 3.11+ 和 `curl`。

```bash
git clone https://github.com/SamuelSupe/zerometrics.git
cd zerometrics
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
make tools
make build-all
bin="$CARGO_TARGET_DIR/release/zerometrics"
```

构建完成后，终端会打印 `zerometrics 0.8.2`（以及独立的 `zeroagent` 二进制）。后续命令的工作目录改为仓库根目录。
:::

## 2. 签发本地凭据

[单机配置](https://github.com/SamuelSupe/zerometrics/blob/main/examples/standalone.yaml) 在新卷中创建两个租户。运行以下命令，先为默认租户 `101` 创建签发密钥和凭据，再用同一密钥为 `202` 签发凭据。生产环境还可直接切换为 **OIDC/JWKS + 标签级 RBAC**，详见[多云无密 IAM 与 OIDC RBAC](./docs/tenancy.md)。

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
```

脚本在 `run/local/auth/` 下按权限分别生成文件。`.headers` 包含租户编号和完整授权请求头，供 `curl` 使用；`.token` 只包含令牌原文，供采集器、内置 Web UI 或 Grafana 数据源使用。

::: tip 续签已有凭据
演练令牌一小时后过期。再次运行 `python3 scripts/tenant_dev.py --tenant 101` 即可续签并保留已有 `issuer.key`。如果修改过授权代次，还需通过 `--epoch` 指定当前代次。签发密钥只留在本地，客户端只取所需权限的令牌。
:::

## 3. 校验配置并启动

首次启动请使用空目录（若从 **v0.7.0+** 升级，直接指向原有 `data_dir` 即可透明双读并由后台压实无感升级至 `MIN2` 格式，详见[存储升级兼容](./docs/upgrade.md)）。单机的 HTTP（含内置 Web UI）和 OTLP/gRPC 分别监听本机的 `8428` 和 `4317` 端口。

```bash
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

保持进程在前台运行。配置检查通过后，服务会在启动时校验端口、I/O 引擎（默认 `--io-engine auto` 自动探测原生 Linux `io_uring`）和数据目录。

## 4. 验证第一条查询、内置 Web UI 与热重载

另开一个终端，进入与服务进程相同的目录。先检查服务就绪状态：

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
```

看到 `ready` 后，用只读凭据执行 `vector(1)`：

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  "$base/api/v1/query" --data-urlencode 'query=vector(1)' \
  | python3 -m json.tool
```

响应中 `status` 应为 `success`，`data.resultType` 为 `vector`，`data.result[0].value` 第二项为字符串 `"1"`。接着可以体验 v0.8.2 的核心运维入口：

- **内置零 CDN Web UI**：浏览器打开 `http://127.0.0.1:8428/`（或 `/ui/`），填入租户 `101` 与对应 Token，即可直接执行 PromQL 即时/范围查询、查看 Exemplars、检查 TSDB 基数分布（`/api/v1/status/tsdb`、`/api/v1/status/cardinality`）与集群健康状态。
- **验证 `io_uring` 与 73×2 Zerolang SIMD 内核**：

```bash
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" \
  | grep -E '^zerometrics_(io_uring_enabled|zerolang_enabled)'
```

- **验证零停机配置热重载**：修改日志级别、基数上限、Exemplars 策略或 OIDC/RBAC 规则后，发送 `SIGHUP` 或调用 `POST /-/reload`（先全量校验，错误配置自动拒绝且不中断服务）：

```bash
curl -fsS -X POST -H @run/local/auth/101.platform.headers "$base/-/reload"
```

接下来可以部署 [ZeroAgent 0.8.2](./zeroagent.md) 或按[接入指标与看板](./connect.md)写入 Prometheus / OpenTelemetry 真实样本，或前往[部署、打包与 K8s Operator](./deploy.md)迁移至生产环境。

## 停止与重启

在服务终端按 `Ctrl+C`，等待进程优雅退出。下次回到解压目录，用相同配置和数据目录重启，按需续签凭据：

```bash
./zerometrics --config examples/standalone.yaml
```

租户 `101` 的示例策略默认不自动删除历史数据。长期运行前，请在[多云无密 IAM、OIDC RBAC 与分层](./docs/tenancy.md)中设置保留期、配额、基数限流与备份策略。启动异常、I/O 调优或存储恢复请查阅[单机运维手册](./docs/operations.md)。
