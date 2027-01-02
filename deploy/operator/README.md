# ZeroMetrics Kubernetes Operator (`zm-operator`)

A lightweight, production-grade Kubernetes Operator for `ZeroMetricsCluster` (`zerometrics.io/v1alpha1`, short name `zmc`), implemented in pure Go standard library (`net/http`, `crypto/tls`, `encoding/json`, `context`, `sync`) with zero third-party module dependencies.

## Architecture

For each `ZeroMetricsCluster` custom resource, the reconciler manages:

| Resource | Name | Purpose |
| --- | --- | --- |
| Headless Service | `<name>-storage-headless` | Stable DNS SRV / per-pod DNS records (`:9400` RPC, `:9430` HTTP) for dynamic peer discovery |
| Client Services | `<name>-insert`, `<name>-select` | ClusterIP services for ingestion (`:8428` HTTP, `:4317` gRPC, `:9440` mgmt) and PromQL (`:8429` HTTP, `:9442` mgmt) |
| ConfigMap | `<name>-config` | Deterministic YAML cluster configuration with SHA-256 `zerometrics.io/config-hash` annotation |
| Storage StatefulSet | `<name>-storage` | RF3+ HA `zm-storage` tier with PVCs, failure-domain zones, ambient IAM or Secret-mounted object storage credentials |
| Gateway Deployments | `<name>-insert`, `<name>-select` | Horizontally scalable stateless ingestion and query tiers |
| Managed Collector Tier (`spec.agent`) | `<name>-agent`, `<name>-agent-config` | Optional consistent-hash sharded `zeroagent` (`v0.8.1`) StatefulSet + PVC disk spool auto-wired to `<name>-insert:8428/api/v1/write` via Remote Write v2 + Zstd |

Default v0.8.1 container images:
- Operator controller: `ghcr.io/samuelsupe/zerometrics-operator:0.8.1`
- ZeroMetrics TSDB / cluster nodes: `ghcr.io/samuelsupe/zerometrics:0.8.1`
- ZeroAgent collector tier: `ghcr.io/samuelsupe/zeroagent:0.8.1`

## Quickstart

```bash
# 1. Install the ZeroMetricsCluster CRD
kubectl apply -f deploy/operator/config/crd/zerometrics.io_zerometricsclusters.yaml

# 2. Create namespace, ServiceAccount, and least-privilege RBAC
kubectl apply -f deploy/operator/config/rbac/rbac.yaml

# 3. Deploy the hardened operator controller
kubectl apply -f deploy/operator/config/manager/deployment.yaml

# 4. Create a production ZeroMetricsCluster
kubectl create namespace observability --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml

# 5. Inspect cluster status
kubectl -n observability get zmc
```

## Safe Online Scale-Out & Scale-In Reshard Gating

The operator coordinates storage topology changes with ZeroMetrics's online resharding API so no data is orphaned or lost during scaling:

- **Scale-Out (`desired > current` storage replicas)**:
  1. Expands the `<name>-storage` StatefulSet to `desired` replicas and sets `status.phase = Scaling`.
  2. Waits until all new storage pods report `Ready`.
  3. Invokes `POST /api/v1/admin/cluster/scale` with `{"action": "add", "nodes": [...]}` to register the new storage pods and initiate minimal-movement RF3 resharding (`status.phase = Resharding`).
  4. Polls `GET /api/v1/status/cluster` until `reshard.phase == "completed"`, then marks `status.phase = Ready`.

- **Scale-In (`desired < current` storage replicas)**:
  1. **Never shrinks the StatefulSet before evacuating data** (when `spec.autoscale.drainBeforeShrink` is true, the default).
  2. Invokes `POST /api/v1/admin/cluster/scale` with `{"action": "remove", "nodes": [...]}` for the departing highest-ordinal pods and sets `status.phase = Resharding`.
  3. Continuously polls `GET /api/v1/status/cluster` while leaving StatefulSet `replicas` untouched during `planning`/`staging_overlap`/`migrating`/`verifying`/`cutting_over`/`cleaning_up`.
  4. Only after `reshard.phase == "completed"` does the operator shrink `<name>-storage` to `desired` replicas and mark `status.phase = Ready`. If reshard fails, the StatefulSet is kept at its pre-shrink size and `status.phase` is marked `Degraded`.

## Live Hot-Reload Flow

When `spec.hotReload.enabled` is `true` (default):

1. Updating runtime settings (exemplars, cardinality limits, auth/RBAC roles, object storage config, discovery timers) produces a new deterministic YAML payload and SHA-256 `configHash`.
2. The operator updates the `<name>-config` ConfigMap **without** changing PodTemplate annotations, avoiding destructive StatefulSet/Deployment rolling restarts.
3. The operator sends `POST <spec.hotReload.endpointPath>` (default `/-/reload`) to every running ready cluster pod and updates `status.configHash` + increments `zm_operator_hot_reloads_total`.

When `spec.hotReload.enabled` is `false`, `zerometrics.io/config-hash` is propagated onto PodTemplate annotations to trigger a standard Kubernetes rolling update.

## Observability & Health Endpoints

The controller listens on `--metrics-addr` (default `:8080`):

- `GET /healthz` — liveness probe (`200 ok`)
- `GET /readyz` — readiness probe (`200 ready` once watch/reconcile loop is initialized)
- `GET /metrics` — Prometheus exposition format:
  - `zm_operator_reconciles_total`
  - `zm_operator_reconcile_errors_total`
  - `zm_operator_hot_reloads_total`
  - `zm_operator_scale_operations_total{direction="scale_out|scale_in"}`

## Local Verification & Build

```bash
cd deploy/operator
gofmt -l .
go vet ./...
go test -v -race ./...
go build -o ./bin/zm-operator ./cmd/zm-operator
```
