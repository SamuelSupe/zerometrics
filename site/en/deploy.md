---
description: Production deployment and packaging guide for ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 covering install script, .deb/.rpm, Docker Compose, Helm v3 Charts, Kubernetes Operator (auto-resharding + spec.agent), multi-cloud Ambient IAM, OIDC RBAC, and hot reload.
---

# Deploy, Packaging & Kubernetes Operator

**ZeroMetrics 0.8.0 + ZeroAgent 0.8.0** (released under the [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE)) ship complete distribution artifacts for bare-metal hosts, Linux packages, containers, Helm v3 Charts, and a zero-dependency Kubernetes Operator—every release bundle verified with `SHA256SUMS`.

| Distribution | Best For | Artifact / Source Path | Managed Ops & Orchestration |
| --- | --- | --- | --- |
| [One-Line Install Script](#install-script) | Bare-metal, VMs, air-gapped hosts | `scripts/install.sh` | Supports `--systemd` & offline `--from-tar` |
| [Debian / Ubuntu `.deb`](#deb) | Ubuntu / Debian production servers | `zerometrics_0.8.0_{amd64,arm64}.deb`<br>`zeroagent_0.8.0_{amd64,arm64}.deb` | Hardened systemd + `conffiles` preservation |
| [RHEL / Rocky / Fedora `.rpm`](#rpm) | RHEL 8/9, Rocky, Alma, Fedora | `zerometrics-0.8.0-1.{x86_64,aarch64}.rpm`<br>`zeroagent-0.8.0-1.{x86_64,aarch64}.rpm` | Hardened systemd + `config(noreplace)` |
| [Portable Archive `.tar.gz`](#tarball) | Any Linux distro, side-by-side installs | `zerometrics-0.8.0-linux-{x86_64,aarch64}.tar.gz` | All 7 binaries + unit templates + examples |
| [Docker & Docker Compose](#docker) | Grafana stack, ZeroAgent stack, 3-node HA | `deploy/docker/` | Standalone + Grafana, Agent stack, 3-node cluster |
| [Kubernetes Helm v3 Charts](#helm) | K8s standalone, cluster & standalone ZeroAgent | `deploy/helm/zerometrics`<br>`deploy/helm/zeroagent` | StatefulSet / DaemonSet / Deployment / RBAC / PDB / ServiceMonitor |
| [**Kubernetes Operator (`zm-operator`)**](#operator) | Automated K8s clusters, safe auto-resharding, zero-restart reload | `deploy/operator/` (`ZeroMetricsCluster` CRD) | Pure-Go zero external deps; drain-before-shrink RF3 + `spec.agent` |
| [Homebrew & Local Multi-Arch Builds](#homebrew) | Linuxbrew & offline package pipelines | `packaging/homebrew/zerometrics.rb` / `Makefile` | `make pkg-all` / `make pkg-helm` / `nfpm-zeroagent.yaml` |

Standard release bundles include all **7 binaries**: `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zmmigrate`, and the lightweight **`zeroagent`** edge collector (`11.52 MiB`, also shipped as dedicated standalone `zeroagent` `.deb`/`.rpm` packages and container image).

## 1. One-Line Install Script {#install-script}

The POSIX `sh` installer `scripts/install.sh` auto-detects host architecture (`x86_64` / `aarch64`), downloads the target release, and verifies SHA-256 digests before installing:

```bash
# Install the latest release into /usr/local/bin
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh

# Pin v0.8.0 and provision systemd unit, default config, and zerometrics system user
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.0 --systemd
```

Key flags: `--version <v0.8.0|latest>`, `--dir <install_dir>`, `--systemd`, `--role <standalone|storage|insert|select>`, `--from-tar <local.tar.gz>` (air-gapped offline install), `--dry-run`, and `--uninstall`.

```bash
# Air-gapped offline install
sudo sh scripts/install.sh --from-tar ./zerometrics-0.8.0-linux-$(uname -m).tar.gz --systemd

# Install only the cluster storage role
sudo sh scripts/install.sh --version v0.8.0 --systemd --role storage
```

## 2. Debian / Ubuntu `.deb` Packages (TSDB & Standalone ZeroAgent) {#deb}

Download matching `.deb` packages (`amd64` or `arm64`) from [GitHub Releases v0.8.0](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.0):

```bash
ARCH=$(dpkg --print-architecture)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0"

# 1. Full ZeroMetrics 0.8.0 package
curl -fLsS -O "$URL/zerometrics_0.8.0_${ARCH}.deb"
curl -fLsS -O "$URL/zerometrics_0.8.0_${ARCH}.deb.sha256"
sha256sum --check "zerometrics_0.8.0_${ARCH}.deb.sha256"
sudo dpkg -i "zerometrics_0.8.0_${ARCH}.deb"

# 2. Standalone lightweight ZeroAgent 0.8.0 package (for edge / workload hosts)
curl -fLsS -O "$URL/zeroagent_0.8.0_${ARCH}.deb"
curl -fLsS -O "$URL/zeroagent_0.8.0_${ARCH}.deb.sha256"
sha256sum --check "zeroagent_0.8.0_${ARCH}.deb.sha256"
sudo dpkg -i "zeroagent_0.8.0_${ARCH}.deb"
```

### Standard Package Paths & systemd Integration

- **ZeroMetrics layout**: `/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zmmigrate}`, `/etc/zerometrics/zerometrics.yaml` (`conffiles`), `/etc/default/zerometrics`, `/lib/systemd/system/zerometrics{,-storage,-insert,-select}.service`, `/var/lib/zerometrics`.
- **ZeroAgent layout**: `/usr/bin/zeroagent`, `/etc/zeroagent/zeroagent.yaml` (`conffiles`), `/etc/default/zeroagent`, `/lib/systemd/system/zeroagent.service`, `/var/lib/zeroagent/spool`.
- All systemd units run as non-root `User=zerometrics` with `LimitNOFILE=1048576`, `LimitMEMLOCK=infinity`, `ProtectSystem=strict`, and `ExecReload=/bin/kill -HUP $MAINPID` for zero-downtime hot reload.

```bash
sudo -u zerometrics /usr/bin/zerometrics --config /etc/zerometrics/zerometrics.yaml --check-config
sudo systemctl enable --now zerometrics
sudo systemctl reload zerometrics        # Atomic SIGHUP live config reload

# Manage ZeroAgent
sudo -u zerometrics /usr/bin/zeroagent --config /etc/zeroagent/zeroagent.yaml --check-config
sudo systemctl enable --now zeroagent
sudo systemctl reload zeroagent
```

## 3. RHEL / Rocky / Alma / Fedora `.rpm` Packages {#rpm}

Standard RPM v4 packages are published for `x86_64` and `aarch64` alongside `packaging/rpm/zerometrics.spec`, `packaging/nfpm.yaml`, and `packaging/nfpm-zeroagent.yaml`:

```bash
ARCH=$(uname -m)
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0"

curl -fLsS -O "$URL/zerometrics-0.8.0-1.${ARCH}.rpm"
curl -fLsS -O "$URL/zerometrics-0.8.0-1.${ARCH}.rpm.sha256"
sha256sum --check "zerometrics-0.8.0-1.${ARCH}.rpm.sha256"
sudo dnf install -y "./zerometrics-0.8.0-1.${ARCH}.rpm"

# Standalone ZeroAgent RPM package
curl -fLsS -O "$URL/zeroagent-0.8.0-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.0-1.${ARCH}.rpm"
```

## 4. Portable Binary Archive `.tar.gz` + `SHA256SUMS` {#tarball}

```bash
PKG="zerometrics-0.8.0-linux-$(uname -m)"
URL="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0"
curl -fLsS -O "$URL/$PKG.tar.gz"
curl -fLsS -O "$URL/$PKG.tar.gz.sha256"
sha256sum --check "$PKG.tar.gz.sha256"
tar xzf "$PKG.tar.gz"
cd "$PKG"
sha256sum --check --quiet SHA256SUMS
```

Contains all 7 binaries (`zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zeroagent`, `zmmigrate`), `packaging/systemd/` templates, `examples/`, `scripts/`, and `docs/`.

## 5. Docker & Docker Compose {#docker}

`deploy/docker/` ships production Dockerfiles (all labeled `org.opencontainers.image.licenses="Apache-2.0"`, non-root runtime) and Compose stacks:

- **`deploy/docker/Dockerfile` & `Dockerfile.release`**: Production ZeroMetrics image (`EXPOSE 8428 4317`, `HEALTHCHECK /-/healthy`).
- **`deploy/docker/Dockerfile.zeroagent`**: Minimal standalone ZeroAgent image (compiles only `--bin zeroagent`, non-root UID `10001`).
- **`deploy/docker/docker-compose.yml`**: Standalone ZeroMetrics + pre-provisioned Grafana.
- **`deploy/docker/docker-compose.agent.yml`**: End-to-end ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 stack (RW v2 Zstd + persistent `ZMSPOOL1` volume).
- **`deploy/docker/docker-compose.cluster.yml`**: 3-storage + `zm-insert` + `zm-select` Shared Nothing high-availability cluster.

```bash
# Standalone ZeroMetrics + Grafana
docker compose -f deploy/docker/docker-compose.yml up -d

# ZeroMetrics + ZeroAgent stack (TSDB Web UI :8428, ZeroAgent UI :8429)
docker compose -f deploy/docker/docker-compose.agent.yml up -d

# 3-node HA cluster
docker compose -f deploy/docker/docker-compose.cluster.yml up -d
```

::: tip Enabling Native Linux `io_uring` in Containers
The Compose templates pre-configure `ulimits.memlock: -1` and `nofile: 1048576`. If your host Docker seccomp profile blocks `io_uring_*` syscalls, supply a custom seccomp profile allowing them; otherwise `io_engine: auto` detects the restriction cleanly and falls back to POSIX I/O with zero data loss.
:::

## 6. Kubernetes Helm v3 Charts (`zerometrics` & `zeroagent`) {#helm}

### A. ZeroMetrics TSDB Chart (`deploy/helm/zerometrics`)

```bash
# Standalone install (persistent PVC + io_engine=auto + built-in Web UI)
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

### B. ZeroAgent 0.8.0 Chart (`deploy/helm/zeroagent`)

Supports **3 workload modes** (`statefulset`, `daemonset`, `deployment`), least-privilege read-only Kubernetes SD `ClusterRole`, automatic `POD_NAME` injection for zero-config consistent-hash sharding, and optional OTLP/gRPC `:4317`:

```bash
# Mode 1: StatefulSet consistent-hash scrape sharding + PVC disk spool (recommended for large clusters)
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset \
  --set replicas=3 \
  --set otlpGrpc.enabled=true \
  --set persistence.size=20Gi

# Mode 2: DaemonSet node-local scraper (auto-injects NODE_NAME)
helm upgrade --install zeroagent-node deploy/helm/zeroagent \
  --namespace observability --set mode=daemonset

# Mode 3: Deployment stateless multi-protocol push gateway
helm upgrade --install zeroagent-push deploy/helm/zeroagent \
  --namespace observability --set mode=deployment --set replicas=2 --set otlpGrpc.enabled=true
```

## 7. Kubernetes Operator (`zm-operator`) & Online Auto-Resharding {#operator}

`deploy/operator/` provides a pure-Go Kubernetes Operator with zero third-party module dependencies managing `ZeroMetricsCluster` (`zerometrics.io/v1alpha1`, short name `zmc`) along with integrated `spec.agent` collectors:

```bash
# 1. Install CRD, least-privilege RBAC, and the operator controller
kubectl apply -f deploy/operator/config/crd/zerometrics.io_zerometricsclusters.yaml
kubectl apply -f deploy/operator/config/rbac/rbac.yaml
kubectl apply -f deploy/operator/config/manager/deployment.yaml

# 2. Deploy a full ZeroMetricsCluster (3 storage nodes + insert/select + spec.agent)
kubectl create namespace observability --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml
kubectl -n observability get zmc
```

### Operator Automation Guarantees

- **Safe Online Scale-Out & Drain-Before-Shrink Scale-In (RF3 Minimal-Movement Resharding)**:
  - **Scale-Out**: Expands `<name>-storage` StatefulSet, waits until new pods report `Ready`, then invokes `POST /api/v1/admin/cluster/scale` (`{"action":"add","nodes":[...]}`) using weighted Rendezvous hashing (`N → N+1` moves only `~1/(N+1)` replicas), polling `GET /api/v1/status/cluster` until `reshard.phase == "completed"`.
  - **Scale-In (`drainBeforeShrink: true` by default)**: Never shrinks the StatefulSet before evacuating data—invokes `POST /api/v1/admin/cluster/scale` (`{"action":"remove","nodes":[...]}`), polls every reshard phase (`planning → staging_overlap → migrating → verifying → cutting_over → cleaning_up → completed`), and only scales down pods after lossless evacuation succeeds (marking `Degraded` without shrinking on failure).
- **Native `spec.agent` Provisioning**: Enabling `spec.agent.enabled: true` automatically provisions `<cluster>-agent` StatefulSet, PVC-backed `ZMSPOOL1` volumes, and ConfigMaps auto-wired to `http://<cluster>-insert:8428/api/v1/write` (RW v2 + Zstd) with automatic `POD_NAME` sharding.
- **Zero-Restart Live Hot Reload**: With `spec.hotReload.enabled: true` (default), runtime changes to cardinality limits, exemplars, OIDC/RBAC, object stores, or `spec.agent` update ConfigMaps and trigger `POST /-/reload` across ready pods instead of rolling restarts.

## 8. v0.8.0 Enterprise Operational Capabilities {#enterprise-ops}

### Embedded Zero-CDN Web UI & Atomic Hot Reload (`SIGHUP` / `/-/reload`)
- Standalone (`:8428`) and `zm-select` (`:8429`) embed a single-binary zero-CDN Web UI (`/`, `/ui/`) for PromQL exploration, Exemplars, TSDB/cardinality diagnostics, and redacted configuration inspection.
- Both Unix `SIGHUP` and authenticated `POST /-/reload` (full disk reload or inline JSON/YAML patch) enforce **validate-before-swap**, live-updating `log_level`, `cardinality`, `exemplars`, OIDC/JWKS/RBAC validators, and slow-query thresholds without dropping connections.

### Native Exemplars & Per-Metric Cardinality Limiter
- Persists RW v1/v2 and OTLP exemplars atomically in `exemplars.bin` (`ZMEX0001`), controlled by `exemplars.mode: store|drop|reject`.
- Enforces `max_series_per_metric`, `max_values_per_label`, `max_label_names_per_series`, `max_label_value_len`, and per-metric/per-label overrides—isolating runaway series without rejecting healthy metrics in the same batch.

### Multi-Cloud Ambient IAM & OIDC/JWKS Label-Level RBAC
- `object_stores.<name>.service` supports `fs`, `s3` (`minio`), `gcs`, `azblob` (`azure`), `oss` (Alibaba Cloud), and `cos` (Tencent Cloud) with `credential_mode: ambient` for zero-secret AWS IRSA/IMDSv2, GCP Workload Identity, Azure Managed Identity, Alibaba RRSA, and Tencent CAM authentication.
- `auth.mode: oidc` validates asymmetric IdP JWKS (`RS/ES/EdDSA`) and enforces zero-bypass AST label-level RBAC. See [Ambient IAM, OIDC RBAC & Tiering](./docs/tenancy.md).

### Permanent v0.7.0+ On-Disk Upgrade Compatibility
- ZeroMetrics 0.8.0 preserves 0-ULP dual-read compatibility for all persisted storage written by `>= v0.7.0` (`ZMSEG007` `MINI` & `MIN2`, `ZMPS0003`, `MANIFEST`, `wal-*.log`, `latest-*.idx`, `exemplars.bin`) with transparent background compaction upgrades. See [v0.7.0+ Upgrade Compat & Rollback](./docs/upgrade.md).

## 9. Homebrew, Local Multi-Arch Builds & Linux `io_uring` Tuning {#homebrew}

```bash
# Homebrew (Linux ARM64 / AMD64)
brew install --formula packaging/homebrew/zerometrics.rb

# Build all release artifacts from source (inside Linux / OrbStack Linux)
make tools
make build-all
make pkg-all          # Build .tar.gz / .deb / .rpm + .sha256
make pkg-helm         # Package zerometrics-0.8.0.tgz
```

### Linux `io_uring` Precedence & Monitoring

Both ZeroMetrics and ZeroAgent resolve their I/O engine in order: CLI (`--io-engine auto|uring|posix`) > environment variable (`ZM_IO_ENGINE`) > config file (`io_engine: auto`). In production, keep systemd `LimitMEMLOCK=infinity`, `LimitNOFILE=1048576`, `--verify-segments footer_and_index`, and `--segment-compression auto`, and alert on any non-zero `zerometrics_io_uring_fallbacks_total`.

See [Standalone Ops, Web UI & Reload](./docs/operations.md), [Cluster Ops, Resharding & Recovery](./docs/cluster.md), and the [ZeroAgent Operations Guide](./docs/zeroagent.md) for deep configuration references.
