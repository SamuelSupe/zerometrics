---
description: Install and launch ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 via one-line script, .deb/.rpm, Docker Compose, or portable tarball, explore the built-in Web UI, test hot reload, and run your first PromQL query.
---

# Quick Start

Start a **ZeroMetrics 0.8.2** standalone instance in minutes, execute your first PromQL query under tenant `101`, explore the embedded zero-CDN Web UI, and optionally pair it with **ZeroAgent 0.8.2**.

## Choose an Installation Method

For production hosts or containers, pick one of the ready-to-run options below (see [Deploy, Packaging & K8s Operator](./deploy.md) for systemd units, Helm v3 Charts, and the `zm-operator` Kubernetes Operator):

::: code-group

```bash [One-Line Script (Recommended)]
# Download v0.8.2, verify SHA-256 automatically, and install to /usr/local/bin (append --systemd for service setup)
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.2
```

```bash [Debian / Ubuntu (.deb)]
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zerometrics_0.8.2_${ARCH}.deb"
sudo dpkg -i "zerometrics_0.8.2_${ARCH}.deb"
# Optional standalone ZeroAgent collector package (11.52 MiB):
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zeroagent_0.8.2_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.2_${ARCH}.deb"
```

```bash [RHEL / Rocky (.rpm)]
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2/zerometrics-0.8.2-1.${ARCH}.rpm"
sudo dnf install -y "./zerometrics-0.8.2-1.${ARCH}.rpm"
```

```bash [Docker Compose]
# Standalone ZeroMetrics 0.8.2 + pre-provisioned Grafana datasource
docker compose -f deploy/docker/docker-compose.yml up -d

# Or launch ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 (RW v2 Zstd + persistent ZMSPOOL1 volume)
docker compose -f deploy/docker/docker-compose.agent.yml up -d
```

:::

The walkthrough below uses the **portable `.tar.gz` release archive** (no root required) for a complete local standalone exercise.

## 1. Download and Verify the v0.8.2 Release Archive

Open an empty directory on Linux (or **OrbStack Linux**) with `curl`, `tar`, `sha256sum`, and Python 3 available. The commands below pick the matching [v0.8.2 release bundle](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.2) via `uname -m` (`aarch64` or `x86_64`), containing `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zeroagent`, and `zmmigrate`.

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

Confirm that the archive checksum prints `OK` and the internal `SHA256SUMS` check exits cleanly before continuing. Keep this terminal open so `$bin` remains set.

::: details Optional · Build from Source (Run on Linux / OrbStack Linux)
Skip the download step if you want to modify the source or build packages locally. Make sure Git, Rust 1.95+ (with Cargo), GNU Make, a C toolchain, `protoc`, Python 3.11+, and `curl` are installed.

```bash
git clone https://github.com/SamuelSupe/zerometrics.git
cd zerometrics
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
make tools
make build-all
bin="$CARGO_TARGET_DIR/release/zerometrics"
```

Once built, the terminal prints `zerometrics 0.8.2` alongside the standalone `zeroagent` binary. Run the remaining commands from the repository root.
:::

## 2. Issue Local Credentials

The [standalone configuration](https://github.com/SamuelSupe/zerometrics/blob/main/examples/standalone.yaml) provisions two tenants on a fresh volume. Generate a signing key and credentials for default tenant `101`, then issue credentials for tenant `202` with the same key. For production identity providers, you can switch directly to **OIDC/JWKS + Label-Level RBAC** (see [Ambient IAM, OIDC RBAC & Tiering](./docs/tenancy.md)).

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
```

The script writes per-role credential files under `run/local/auth/`. `.headers` files carry both tenant and authorization headers for `curl`; `.token` files hold the raw bearer token for collectors, the built-in Web UI, or Grafana datasources.

::: tip Renewing Local Credentials
Demo tokens expire after one hour. Re-run `python3 scripts/tenant_dev.py --tenant 101` to refresh them while keeping the existing `issuer.key`. If you rotated the auth epoch, pass `--epoch` with the current value. Keep the signing key local and distribute only the narrowest token each client needs.
:::

## 3. Validate Configuration and Start

Use an empty directory on first boot (when upgrading from **v0.7.0+**, point directly at your existing `data_dir` for seamless dual-read compatibility and transparent background `MINI -> MIN2` compaction upgrades—see [v0.7.0+ Upgrade Compat](./docs/upgrade.md)). HTTP (including the embedded Web UI) and OTLP/gRPC listen on `127.0.0.1:8428` and `127.0.0.1:4317`.

```bash
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

Keep the process running in the foreground. Once configuration validation passes, the server verifies ports, the I/O engine (default `--io-engine auto` probes native Linux `io_uring`), and the data directory.

## 4. Verify Your First Query, Built-In Web UI & Hot Reload

Open a second terminal in the same working directory and check readiness first:

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
```

Once `ready` is returned, run `vector(1)` with read-only credentials:

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  "$base/api/v1/query" --data-urlencode 'query=vector(1)' \
  | python3 -m json.tool
```

Verify that `status` is `success`, `data.resultType` is `vector`, and `data.result[0].value[1]` is `"1"`. Then try v0.8.2's operational workflows:

- **Embedded zero-CDN Web UI**: Open `http://127.0.0.1:8428/` (or `/ui/`) in your browser, enter tenant `101` and your token, and interactively run PromQL instant/range queries, inspect Exemplars, check TSDB cardinality (`/api/v1/status/tsdb`, `/api/v1/status/cardinality`), and monitor cluster health.
- **Verify `io_uring` and 73×2 Zerolang SIMD kernels**:

```bash
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" \
  | grep -E '^zerometrics_(io_uring_enabled|zerolang_enabled)'
```

- **Test zero-downtime live hot reload**: After adjusting `log_level`, cardinality limits, exemplars settings, or OIDC/RBAC rules, send `SIGHUP` or invoke `POST /-/reload` (strict validate-before-swap keeps the running state untouched on invalid config):

```bash
curl -fsS -X POST -H @run/local/auth/101.platform.headers "$base/-/reload"
```

Next, deploy [ZeroAgent 0.8.2](./zeroagent.md), follow [Connect & Grafana](./connect.md) to ingest live Prometheus or OpenTelemetry samples, or visit [Deploy, Packaging & K8s Operator](./deploy.md) for production orchestration.

## Stop and Restart

Press `Ctrl+C` in the server terminal and wait for graceful shutdown. Restart later with the same config and data directory, renewing local credentials if expired:

```bash
./zerometrics --config examples/standalone.yaml
```

The demo policy for tenant `101` disables automatic retention expiry by default. Before production workloads, configure retention, quotas, cardinality limits, and backups in [Ambient IAM, OIDC RBAC & Tiering](./docs/tenancy.md). For startup errors, I/O tuning, or recovery, consult [Standalone Ops, Web UI & Reload](./docs/operations.md).
