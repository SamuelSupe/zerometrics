---
description: Install and launch a standalone ZeroMetrics 0.7.0 instance via one-line script, .deb/.rpm, Docker Compose, or portable tarball, issue local tenant credentials, and run your first PromQL query.
---

# Quick Start

Start a **ZeroMetrics 0.7.0** instance in minutes and execute your first PromQL query under tenant `101`. You can complete this end-to-end verification even before ingesting any samples.

## Choose an Installation Method

For production servers or container environments, use one of the ready-to-run options below (see [Deployment & Packaging](./deploy.md) for full systemd, Docker HA, and Kubernetes Helm v3 Chart instructions):

::: code-group

```bash [One-Line Script (Recommended)]
# Download v0.7.0, verify SHA-256 automatically, and install to /usr/local/bin (append --systemd to set up the service)
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.7.0
```

```bash [Debian / Ubuntu (.deb)]
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0/zerometrics_0.7.0_${ARCH}.deb"
sudo dpkg -i "zerometrics_0.7.0_${ARCH}.deb"
```

```bash [RHEL / Rocky (.rpm)]
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0/zerometrics-0.7.0-1.${ARCH}.rpm"
sudo dnf install -y "./zerometrics-0.7.0-1.${ARCH}.rpm"
```

```bash [Docker Compose]
# Standalone ZeroMetrics + pre-provisioned Grafana datasource
docker compose -f deploy/docker/docker-compose.yml up -d
```

:::

The walkthrough below uses the **portable `.tar.gz` release archive** (no root required) to run a complete local standalone exercise.

## 1. Download and Verify the v0.7.0 Release Archive

Open an empty directory on Linux (or **OrbStack Linux**) with `curl`, `tar`, `sha256sum`, and Python 3 available. The commands below pick the matching [v0.7.0 release bundle](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0) via `uname -m` (`aarch64` or `x86_64`), containing all 5 Rust binaries plus `zmmigrate`.

```bash
pkg="zerometrics-0.7.0-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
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

Once built, the terminal prints `zerometrics 0.7.0`. Run the remaining commands from the repository root.
:::

## 2. Issue Local Credentials

The [standalone configuration](https://github.com/SamuelSupe/zerometrics/blob/main/examples/standalone.yaml) provisions two tenants on a fresh volume. Run the commands below to generate a signing key and credentials for default tenant `101`, then issue credentials for tenant `202` with the same key.

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
```

The script writes per-role credential files under `run/local/auth/`. `.headers` files contain both the tenant header and authorization header for `curl`; `.token` files contain the raw bearer token for collectors or Grafana datasources.

::: tip Renewing Local Credentials
Demo tokens expire after one hour. Re-run `python3 scripts/tenant_dev.py --tenant 101` to refresh them while keeping the existing `issuer.key`. If you rotated the auth epoch, pass `--epoch` with the current value. Keep the signing key local and distribute only the narrowest token each client needs.
:::

## 3. Validate Configuration and Start

Use an empty data directory on first startup. The example writes data under `run/local/node` with synchronous WAL, automatic native Linux `io_uring` detection (`--io-engine auto`), and fast `footer_and_index` cold-start verification enabled by default. HTTP and OTLP/gRPC listen on `127.0.0.1:8428` and `127.0.0.1:4317`.

```bash
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

Keep the process running in the foreground. Once configuration validation passes, the server verifies ports, the I/O engine, and the data directory during boot.

## 4. Verify Your First Query and `io_uring` Status

Open a second terminal in the same working directory and check service readiness first:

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

Verify that `status` is `success`, `data.resultType` is `vector`, and the second element of `data.result[0].value` is the string `"1"`. To confirm native `io_uring` and Zerolang kernels are active, inspect `/metrics` with platform credentials:

```bash
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" \
  | grep -E '^zerometrics_(io_uring_enabled|zerolang_enabled)'
```

Next, [ingest real samples from Prometheus or OpenTelemetry](./connect.md#prometheus), or visit [Deployment & Packaging](./deploy.md) to move to systemd, Docker Compose, or Kubernetes Helm.

## Stop and Restart

Press `Ctrl+C` in the server terminal and wait for graceful shutdown. Next time, return to the extracted directory, start with the same configuration and data directory, and renew credentials if expired:

```bash
./zerometrics --config examples/standalone.yaml
```

The demo policy for tenant `101` disables automatic retention expiry by default. Before running long-term workloads, configure retention, quotas, and backups in [Tenancy & Storage Tiering](./docs/tenancy.md). For startup errors, I/O tuning, or recovery procedures, consult [Standalone Configuration & Ops](./docs/operations.md).
