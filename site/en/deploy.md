---
description: Production deployment and packaging guide for ZeroMetrics 0.7.0 covering the one-line install script, Debian .deb, RHEL .rpm, portable .tar.gz, Docker Compose, Kubernetes Helm v3 Chart, Homebrew, and Linux io_uring tuning.
---

# Deployment & Packaging

ZeroMetrics 0.7.0 ships complete distribution artifacts for bare-metal hosts, Linux packages, containers, and Kubernetes clusters. Every release artifact includes `SHA256SUMS` verification and covers standalone nodes, hardened systemd units, container stacks, and high-availability clusters.

| Distribution | Best For | Artifact / Source Path | Managed systemd / Orchestration |
| --- | --- | --- | --- |
| [One-Line Install Script](#install-script) | Bare-metal, VMs, air-gapped hosts | `scripts/install.sh` | Supports `--systemd` |
| [Debian / Ubuntu `.deb`](#deb) | Ubuntu / Debian production servers | `zerometrics_0.7.0_{amd64,arm64}.deb` | Bundled systemd + `conffiles` |
| [RHEL / Rocky / Fedora `.rpm`](#rpm) | RHEL 8/9, Rocky, Alma, Fedora | `zerometrics-0.7.0-1.{x86_64,aarch64}.rpm` | Bundled systemd + `noreplace` |
| [Portable Archive `.tar.gz`](#tarball) | Any Linux distro, custom directories | `zerometrics-0.7.0-linux-{x86_64,aarch64}.tar.gz` | Includes unit templates & examples |
| [Docker & Docker Compose](#docker) | Local Grafana stack & 3-node HA lab | `deploy/docker/` | Standalone + Grafana & 3-node HA |
| [Kubernetes Helm v3 Chart](#helm) | Production K8s standalone / cluster | `deploy/helm/zerometrics` / `zerometrics-0.7.0.tgz` | StatefulSet / ServiceMonitor / PDB / NetworkPolicy |
| [Homebrew & Local Multi-Arch Builds](#homebrew) | Linuxbrew & offline package builds | `packaging/homebrew/zerometrics.rb` / `Makefile` | `make pkg-all` / `make pkg-helm` |

All standard release bundles include all **6 components**: the unified `zerometrics` binary, dedicated cluster role binaries `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, and the `zmmigrate` data migration tool.

## 1. One-Line Install Script {#install-script}

The POSIX `sh` installer `scripts/install.sh` auto-detects host architecture (`x86_64` / `aarch64`), downloads the requested release bundle, and enforces SHA-256 verification before installation.

```bash
# Install the latest release into /usr/local/bin
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh

# Pin v0.7.0 and provision systemd unit, default config, and zerometrics system user
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.7.0 --systemd
```

### Common Flags

| Flag | Description |
| --- | --- |
| `--version <v0.7.0\|latest>` | Target release version; defaults to `latest` (resolved via GitHub Releases) |
| `--dir <install_dir>` | Custom binary directory; defaults to `/usr/local/bin` |
| `--systemd` | Installs systemd unit, `/etc/zerometrics/zerometrics.yaml`, `/etc/default/zerometrics`, system user `zerometrics`, and `/var/lib/zerometrics` |
| `--role <standalone\|storage\|insert\|select>` | Combined with `--systemd` to install either standalone or a dedicated cluster role service |
| `--from-tar <local.tar.gz>` | **Offline / air-gapped install**: install directly from a local `.tar.gz` archive with no internet access |
| `--dry-run` | Print the planned actions without modifying the filesystem |
| `--uninstall` | Remove installed binaries and optional systemd units (preserves data directory by default) |

Offline installation and uninstall examples:

```bash
# Air-gapped offline install
sudo sh scripts/install.sh --from-tar ./zerometrics-0.7.0-linux-$(uname -m).tar.gz --systemd

# Install only the cluster storage role
sudo sh scripts/install.sh --version v0.7.0 --systemd --role storage

# Uninstall
sudo sh scripts/install.sh --uninstall
```

## 2. Debian / Ubuntu `.deb` Package {#deb}

Download the matching `.deb` package (`amd64` or `arm64`) from [GitHub Releases v0.7.0](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0):

```bash
ARCH=$(dpkg --print-architecture)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$URL/zerometrics_0.7.0_${ARCH}.deb"
curl -fLsS -O "$URL/zerometrics_0.7.0_${ARCH}.deb.sha256"
sha256sum --check "zerometrics_0.7.0_${ARCH}.deb.sha256"

sudo dpkg -i "zerometrics_0.7.0_${ARCH}.deb"
```

### Standard Package Paths and systemd Integration

- **Binaries**: `/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zmmigrate}`
- **Config files (marked `conffiles` so upgrades preserve local edits)**:
  - `/etc/zerometrics/zerometrics.yaml` (defaults: `data_dir: /var/lib/zerometrics`, `http_addr: 0.0.0.0:8428`, `grpc_addr: 0.0.0.0:4317`, `wal: sync`, `io_engine: auto`, `verify_segments: footer_and_index`, `segment_compression: auto`, `query_block_cache_mib: 2048`)
  - `/etc/default/zerometrics` (defaults: `ZM_IO_ENGINE=auto`, `TOKIO_WORKER_THREADS=`, `RUST_LOG=info`)
- **systemd units**: `/lib/systemd/system/zerometrics.service` plus dedicated cluster role units `zerometrics-{storage,insert,select}.service`, hardened with `User=zerometrics`, `LimitNOFILE=1048576`, `LimitMEMLOCK=infinity`, `ProtectSystem=strict`, and `ReadWritePaths=/var/lib/zerometrics /var/log/zerometrics`.
- **Data & log directories**: `postinst` idempotently creates the `zerometrics` user/group along with `/var/lib/zerometrics` and `/var/log/zerometrics`.

```bash
# Validate config after customizing tenant auth, then enable and start
sudo -u zerometrics /usr/bin/zerometrics --config /etc/zerometrics/zerometrics.yaml --check-config
sudo systemctl enable --now zerometrics
sudo systemctl status zerometrics
sudo journalctl -u zerometrics -f
```

## 3. RHEL / Rocky / Alma / Fedora `.rpm` Package {#rpm}

Standard RPM v4 packages are published for `x86_64` and `aarch64`, alongside `packaging/rpm/zerometrics.spec` and `packaging/nfpm.yaml` for internal release pipelines.

```bash
ARCH=$(uname -m)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$URL/zerometrics-0.7.0-1.${ARCH}.rpm"
curl -fLsS -O "$URL/zerometrics-0.7.0-1.${ARCH}.rpm.sha256"
sha256sum --check "zerometrics-0.7.0-1.${ARCH}.rpm.sha256"

# Install with dnf (RHEL 8/9 / Rocky / Alma / Fedora) or rpm
sudo dnf install -y "./zerometrics-0.7.0-1.${ARCH}.rpm"
# Or: sudo rpm -ivh "./zerometrics-0.7.0-1.${ARCH}.rpm"
```

Paths match the `.deb` layout (systemd units reside under `/usr/lib/systemd/system/zerometrics*.service`, and `/etc/zerometrics/zerometrics.yaml` and `/etc/default/zerometrics` are marked `config(noreplace)`). Manage the service with `systemctl enable --now zerometrics`.

## 4. Portable Binary Archive `.tar.gz` + `SHA256SUMS` {#tarball}

Ideal for environments without a package manager or for side-by-side multi-version installs:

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

The extracted directory includes:
- All 6 executables at the root: `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zmmigrate`
- Systemd unit templates and default configs under `packaging/systemd/`
- `examples/`, `scripts/`, `docs/`, and `third-party/` license notices

## 5. Docker & Docker Compose {#docker}

`deploy/docker/` ships production Dockerfiles and ready-to-run Compose topologies:

- **`deploy/docker/Dockerfile`**: Multi-stage source build (`debian:bookworm-slim` runtime, non-root `zerometrics` user, `HEALTHCHECK /-/healthy`, `EXPOSE 8428 4317`, `VOLUME /var/lib/zerometrics`).
- **`deploy/docker/Dockerfile.release`**: Packages prebuilt multi-arch release archives for fast CI and private-registry builds.
- **`deploy/docker/docker-compose.yml`**: Standalone ZeroMetrics paired with Grafana pre-provisioned via `deploy/docker/grafana-datasource.yaml`.
- **`deploy/docker/docker-compose.cluster.yml`**: 3-storage + `zm-insert` + `zm-select` Shared Nothing high-availability local cluster (using `deploy/docker/cluster.yaml`).

```bash
# Standalone ZeroMetrics + pre-provisioned Grafana
docker compose -f deploy/docker/docker-compose.yml up -d

# 3-node HA cluster (3 storage + insert + select)
docker compose -f deploy/docker/docker-compose.cluster.yml up -d
```

::: tip Enabling Native Linux `io_uring` in Containers
`docker-compose.yml` already sets unlimited `memlock` (`soft: -1`, `hard: -1`) and `nofile: 1048576`:

```yaml
ulimits:
  memlock:
    soft: -1
    hard: -1
  nofile:
    soft: 1048576
    hard: 1048576
```

If your host's default Docker seccomp profile blocks `io_uring_setup` / `io_uring_enter`, supply a custom seccomp profile allowing `io_uring_*` to unlock native `io_uring` acceleration. Otherwise, the default `io_engine: auto` detects the restriction at startup and falls back cleanly to POSIX I/O with zero data loss.
:::

## 6. Kubernetes Helm v3 Chart {#helm}

The Helm v3 Chart lives at `deploy/helm/zerometrics` and is also published as `zerometrics-0.7.0.tgz` on every release.

Templates cover `StatefulSet`, `Service`, `Headless Service`, `ConfigMap`, `ServiceAccount`, optional Prometheus Operator `ServiceMonitor`, `PodDisruptionBudget`, and `NetworkPolicy`.

```bash
# Standalone install (persistent PVC + io_engine=auto)
helm upgrade --install zm deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=standalone \
  --set persistence.size=100Gi \
  --set serviceMonitor.enabled=true

# 3-node Shared Nothing cluster + PDB + NetworkPolicy
helm upgrade --install zm-cluster deploy/helm/zerometrics \
  --namespace monitoring --create-namespace \
  --set mode=cluster \
  --set serviceMonitor.enabled=true \
  --set podDisruptionBudget.enabled=true \
  --set networkPolicy.enabled=true
```

Key `values.yaml` parameters:

| Parameter | Default | Description |
| --- | --- | --- |
| `mode` | `standalone` | `standalone` or `cluster` (3-node high-availability topology) |
| `ioEngine` | `auto` | `auto`, `uring`, or `posix` (requires kernel & seccomp support when using `io_uring`) |
| `wal` | `sync` | `sync` (durable synchronous flush) or `async` |
| `segmentCompression` | `auto` | `auto` (L0 LZ4 + L1+ Zstd), `lz4`, or `zstd` |
| `verifySegments` | `footer_and_index` | `footer_and_index` (fast cold-restart verification) or `full` (full-page verification) |
| `queryBlockCacheMib` | `2048` | Shared query page cache limit per instance (MiB) |
| `serviceMonitor.enabled` | `false` | Registers `/metrics` scraping with Prometheus Operator |
| `podDisruptionBudget.enabled` | `true` | Protects minimum replica availability during rolling upgrades and node drains |
| `networkPolicy.enabled` | `false` | Restricts access to `8428` / `4317` to authorized namespaces and collectors |

## 7. Homebrew Formula & Local Multi-Arch Packaging {#homebrew}

### Homebrew (Linux ARM64 / AMD64)

```bash
brew install --formula packaging/homebrew/zerometrics.rb
zerometrics --version
```

### Build Release Packages Locally (Run on Linux / OrbStack Linux)

The repository `Makefile` and `scripts/package.py` compile all 5 Rust binaries and build `.tar.gz`, `.deb`, `.rpm`, and Helm Chart artifacts:

```bash
make tools            # Download and verify pinned Zerolang toolchain
make build-all        # Build zerometrics / zm-storage / zm-insert / zm-select / zm-ops
make pkg-tar          # Build .tar.gz + .sha256
make pkg-deb          # Build Debian/Ubuntu .deb + .sha256
make pkg-rpm          # Build RHEL/Rocky .rpm + .sha256
make pkg-helm         # Package zerometrics-0.7.0.tgz
make pkg-all          # Build all system packages at once (or run python3 scripts/package.py --format all)
make cross-pkg-all    # Cross-architecture package build
make docker-build     # Build production container image locally
```

## 8. Linux `io_uring` Operational Tuning & Monitoring {#io-uring-ops}

### Engine Selection Precedence

ZeroMetrics 0.7.0 selects its I/O engine in this order:

1. CLI flag: `--io-engine auto|uring|posix` (aliases `io_uring` and `io-uring` also accepted)
2. Environment variable: `ZM_IO_ENGINE=auto|uring|posix` (configured in `/etc/default/zerometrics`)
3. Config file: `io_engine: auto` (default—enables `io_uring` when supported and permitted by the Linux kernel, otherwise falls back to POSIX; setting `uring` explicitly exits with an error if probing fails, useful for strict baseline enforcement)

### Recommended Production Settings

- **systemd limits**: Keep `LimitMEMLOCK=infinity` and `LimitNOFILE=1048576` (pre-configured by `.deb`, `.rpm`, and `install.sh --systemd`).
- **Cold-restart vs. compression trade-offs**:
  - `--verify-segments footer_and_index` (default) verifies segment footers and index digests at boot for 100–135 ms readiness; use `--verify-segments full` for deep disk audits or strict integrity policies.
  - `--segment-compression auto` (default) compresses hot L0 segments with LZ4 for low ingest latency and switches L1+ compactions to parallel Zstd for compact long-term storage; override with `lz4` or `zstd` as needed.

### Core `/metrics` `io_uring` Telemetry

| Metric | Type | Operational Meaning & Healthy Baseline |
| --- | --- | --- |
| `zerometrics_io_uring_enabled` | Gauge | `1` when native `io_uring` is active in the process, `0` when running on POSIX I/O |
| `zerometrics_io_uring_submissions_total` | Counter | Total async SQEs submitted to the submission queue |
| `zerometrics_io_uring_enters_total` | Counter | Total `io_uring_enter` syscalls; `submissions / enters` shows batch efficiency (2.6×–4.0× in cold benchmarks) |
| `zerometrics_io_uring_read_ops_total` / `_read_bytes_total` | Counter | Async read operations and bytes completed via `io_uring` |
| `zerometrics_io_uring_write_ops_total` / `_write_bytes_total` | Counter | Async write operations and bytes completed via `io_uring` |
| `zerometrics_io_uring_fsync_ops_total` | Counter | `fdatasync` / chained sync operations executed via `io_uring` |
| `zerometrics_io_uring_fadvise_ops_total` | Counter | `WILLNEED` prefetch hints issued via `io_uring` |
| `zerometrics_io_uring_fallbacks_total` | Counter | Runtime fallbacks to POSIX I/O; should stay **`0`** in healthy production—any non-zero count warrants checking kernel version, seccomp, or `RLIMIT_MEMLOCK` |

See [Standalone Configuration & Ops](./docs/operations.md) for detailed node configuration and recovery, and [Cluster Deployment & Recovery](./docs/cluster.md) for cluster operations and scaling.
