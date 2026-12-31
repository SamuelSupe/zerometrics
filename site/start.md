---
description: 在 OrbStack Linux 下载并启动 ZeroMetrics 单机，签发本地凭据，用 curl 验证服务就绪和 PromQL 查询。
---

# 快速开始

在本地启动一个 ZeroMetrics 0.6.0 实例，用租户 `101` 执行第一条 PromQL 查询。即使数据库里还没有样本，也能完成这次验证。

## 1. 下载并校验发行包

在 **OrbStack Linux** 中打开一个空目录，准备好 curl、tar、sha256sum 和 Python 3。下面的命令根据 `uname -m` 选择 [v0.6.0 发行包](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.6.0)，支持 `aarch64` 和 `x86_64`。

```bash
pkg="zerometrics-0.6.0-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.6.0"
curl -fLsS -O "$url/$pkg.tar.gz" &&
curl -fLsS -O "$url/$pkg.tar.gz.sha256" &&
sha256sum --check "$pkg.tar.gz.sha256" &&
tar xzf "$pkg.tar.gz" &&
cd "$pkg" &&
sha256sum --check --quiet SHA256SUMS &&
bin=./zerometrics
```

确认压缩包校验输出 `OK`，且包内文件校验没有报错，再继续操作。保留这个终端，后面会用到 `$bin`。

::: details 可选 · 从源码构建
如果要修改源码，可跳过下载发行包的步骤。准备 Git、Rust 1.95+（含 Cargo）、GNU Make、C 编译工具链、`protoc`、Python 3.11+ 和 curl。已检出仓库时，直接进入仓库根目录。

```bash
git clone https://github.com/SamuelSupe/zerometrics.git
cd zerometrics
```

`make tools` 下载并校验指定版本的 Zerolang。首次构建还需要联网下载 Rust 依赖。

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
make tools
make build
bin="$CARGO_TARGET_DIR/release/zerometrics"
```

构建完成后，终端会打印版本号。后续命令中的工作目录改为仓库根目录。
:::

## 2. 签发本地凭据

[单机配置](https://github.com/SamuelSupe/zerometrics/blob/main/examples/standalone.yaml) 在新卷中创建两个租户。运行以下命令，先为默认租户 `101` 创建签发密钥和凭据，再用同一密钥为 `202` 签发凭据。

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
```

脚本在 `run/local/auth/` 下按权限分别生成文件。`.headers` 包含租户编号和完整授权请求头，供 curl 使用。`.token` 只包含令牌，供采集器或数据源使用。

::: tip 续签已有凭据
演练令牌一小时后过期。再次运行 `python3 scripts/tenant_dev.py --tenant 101` 即可续签，保留已有的 `issuer.key`。如果修改过授权代次，还需通过 `--epoch` 指定当前代次。签发密钥只留在本地，客户端只取所需权限的令牌。
:::

## 3. 校验配置并启动

首次启动请使用空目录。示例把数据写入 `run/local/node`，默认同步写入 WAL。单机的 HTTP 和 OTLP/gRPC 分别监听本机的 `8428` 和 `4317` 端口。

```bash
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

保持进程在前台运行。配置检查通过后，服务还会在启动时检查端口和数据文件。

## 4. 验证第一条查询

另开一个 OrbStack Linux 终端，进入与服务进程相同的目录。先检查服务能否接收请求。

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
```

看到 `ready` 后，用只读凭据执行 `vector(1)`。

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  "$base/api/v1/query" --data-urlencode 'query=vector(1)' \
  | python3 -m json.tool
```

响应中 `status` 应为 `success`，`data.resultType` 为 `vector`。展开 `data.result[0].value`，第一项是求值时间，第二项是字符串 `"1"`。这条表达式由引擎直接求值，可以验证租户鉴权和查询接口。

接下来可以[让 Prometheus 写入第一批样本](./connect.md#prometheus)，再用同一只读凭据查回实际指标。

## 停止与重启

在服务终端按 `Ctrl+C`，等待进程退出。下次回到解压目录，用相同配置和数据目录启动，按需续签凭据。源码用户使用上面构建出的 `$bin` 路径。

```bash
./zerometrics --config examples/standalone.yaml
```

租户 `101` 的示例策略默认不自动删除历史数据。长期运行前，请在[租户与冷热分层运维](./docs/tenancy.md)中设置保留期、配额与备份策略。启动异常或存储恢复请查阅[单机运维手册](./docs/operations.md)。
