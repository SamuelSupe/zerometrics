# ZeroMetrics 0.8.0 Cluster Operations

**New v6 clusters (`zerometrics/v6`, keeping `ROUTING_VERSION = 5`) must be initialized with fresh identities, a signed configuration, and empty volumes.** The default [four-node configuration](../../examples/cluster.yaml) demonstrates 3-way synchronous replication, dynamic handoff, and dual gateways. To isolate faults, renew leases, scale membership, or catch up failed members, see [Fault Isolation and Online Changes](cluster-publication.md). For read/write guarantees and visibility boundaries, see [Cluster Architecture](cluster-design.md).

## Local Walkthrough

Run all commands below inside local OrbStack Linux from the repository root or an extracted release tarball. Prerequisites: Bash, `curl`, `flock`, OpenSSL, and Python 3.11+ with `cryptography` (plus PyYAML for YAML-editing drills). Prepare the virtualenv and binaries using the [Build and Verification Guide](testing.md), or point `ZM_BIN` and `ZM_PYTHON` to existing paths.

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
if [ -x "$ZMBASE/py/bin/python" ]; then export ZM_PYTHON="$ZMBASE/py/bin/python"; fi
if [ -x ./zerometrics ]; then export ZM_BIN="$PWD/zerometrics"
else export ZM_BIN="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"; fi
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh --smoke
bash scripts/cluster-dev.sh
```

The first command initializes `run/v05/cluster`, and the second restarts against the same volumes; both verify ingest, querying, and tenant isolation before exiting. The third command leaves the cluster running until you stop it cleanly with `Ctrl+C`. The script never wipes existing directories automatically. The optional flags below each use a separate directory while sharing the same ports, so run only one topology at a time.

| Flag | Topology & Purpose |
| --- | --- |
| *(none)* | [Four nodes](../../examples/cluster.yaml), 64 logical ranges, 256 slots, four failure domains |
| `--indexed` | [Six nodes](../../examples/cluster-indexed.yaml), two nodes in each of three domains, indexed WAL |
| `--tiered` | [Sync tiering](../../examples/cluster-tiered.yaml), separate raw/rollup objects, eviction, and cold reads |
| `--async` | [Async tiering](../../examples/cluster-async.yaml), three nodes, verifies cold reads after background apply |

Variant directories follow `run/v05/cluster-<flag>`, e.g., `bash scripts/cluster-dev.sh --tiered --bootstrap --smoke`. Tiered walkthroughs use absolute paths, local filesystem object storage, and shortened backfill/rollup windows for quick verification. Multiple processes on loopback addresses on a single machine do not simulate independent physical failure domains.

| Role | Default Instances | Business / Diagnostics HTTP | Other Ports |
| --- | --- | --- | --- |
| `zm-storage` | `store-a` through `store-d` | `9430` through `9433` | `9400` on `127.0.0.2` through `.5` |
| `zm-insert` | `insert-a`, `insert-b` | `8428`, `8438` | OTLP/gRPC `4317`, `14317`; management `9440`, `9441` |
| `zm-select` | `select-a`, `select-b` | `8429`, `8439` | Management `9442`, `9443` |
| `zm-admin`, `zm-repair`, `zm-backup` | `admin-a`, `repair-a`, `backup-a` | None | Connect directly from the tool host |

In another terminal with the same `ZM_BIN`, run administrative and query checks against the default cluster:

```bash
bin=${ZM_BIN:-./zerometrics}
root=run/v05/cluster
cfg="$root/deployment.yaml"
trust="$root/deployment.pub"
admin=("$bin" --config "$cfg" --config-public-key "$trust" --role zm-admin --node-id admin-a --operation)
"${admin[@]}" build-info
"${admin[@]}" preflight > "$root/preflight.json"
"${admin[@]}" status > "$root/status.json"
curl -fsS -H "@$root/auth/101.platform.headers" http://127.0.0.1:8429/api/v1/status/cluster
curl -fsSG -H "@$root/auth/101.read.headers" http://127.0.0.1:8429/api/v1/query --data-urlencode 'query=vector(1)'
```

## Deploying on Dedicated Hosts

1. Plan a unique `cluster.id`, `cluster.storage_nodes`, at least three real failure domains, dedicated volume paths, and object namespaces. Reserve disk headroom per node for WAL, snapshots, backfill staging, archive retries, and GC. Relative paths in config are resolved against the **process working directory**; always use absolute paths in production. Optional `dns_srv` updates transport addresses only for authorized nodes and never alters data ownership.
2. List every trusted client in `transport.clients` using prefixes `insert-`, `select-`, `admin-`, `repair-`, and `backup-`. The number of ingest and query gateway identities must match their respective `replicas` counts. `transport.management` assigns a dedicated mTLS address to each gateway. Restrict internal RPC access strictly to these identities. Storage nodes never talk to each other; gateways reach storage nodes, and operational tools reach participating members. Keep clocks synchronized across all hosts.
3. Place `ca.crt`, the instance's own `<id>.crt`, and `<id>.key` inside `transport.identity_dir`. Storage nodes and gateways serving management endpoints also require the **public certificates** of all trusted clients for fingerprint matching. Server certificate DNS SANs must match node IDs. Never distribute private keys belonging to other nodes, JWT issuers, or the config publisher. See [Multi-Tenancy Operations](tenancy.md) for external HTTP/gRPC authentication.
4. Run `"$bin" --role zm-admin --operation host-id` on every gateway host and map each gateway ID to its `host_id` under `cluster.instance_hosts` in the signing input. Omitting it defaults to the signer's local host ID, which is intended only for local walkthroughs. Host identities, process locks, and ports must remain distinct; never clone a host identity and private key across multiple machines.
5. Provide each resident instance with a persistent writable `--node-state-dir` (defaults to `.zm-state-<id>` alongside the config file). Read-only ConfigMaps must configure a separate writable path. This directory tracks anti-rollback state and in-flight publications. Gateways store no sample volumes. Preserve both state directories and storage volumes across restarts.

Generate the publisher signing key once in your signing environment and prepare `input.yaml` referencing your JWT public key path. Deliver the public trust anchor and signed config over independent trust channels. In the example below, `/secure` is accessible only on the signing host:

```bash
"$bin" --role zm-admin --operation keygen --signing-key /secure/publisher.der \
    --config-public-key deployment.pub
"$bin" --role zm-admin --operation sign --config input.yaml --output deployment.yaml \
    --signing-key /secure/publisher.der --config-public-key deployment.pub
```

The genesis configuration generates cluster volume IDs automatically. All subsequent generations must pass the completed `--previous-config`, and signing produces a proposal rather than an active receipt. `--config-public-key` defaults to the config path with a `.pub` extension; never swap the trust anchor casually alongside an unverified config.

Deploy each instance on its host (using either the unified `zerometrics --role ...` binary or the dedicated role binaries `zm-storage`, `zm-insert`, `zm-select`, and `zm-ops`). You can pass `--check-config` before launch to validate signatures and local materials. Pass `--bootstrap` only for initial volume creation on generation 1; omit it on all ordinary restarts.

```bash
"$bin" --config deployment.yaml --role zm-storage --node-id store-a --http-addr 127.0.0.1:9430 --bootstrap
"$bin" --config deployment.yaml --role zm-insert --node-id insert-a
"$bin" --config deployment.yaml --role zm-select --node-id select-a
```

## Repair, Checkpoints, and Disk Replacement

```bash
repair=("$bin" --config "$cfg" --config-public-key "$trust" --role zm-repair --node-id repair-a)
"${admin[@]}" checkpoint --shard 0 --admin-timeout 10m
"${repair[@]}" --once --jobs 4 --rate-mib 16
"${repair[@]}" --once --verify-only --tenant 101 --from-slot 0 --to-slot 64
"${repair[@]}" --once --shard 0
```

- `--shard` selects a physical slot ID, and slot ranges are half-open `[from, to)`. `--jobs` accepts `1` to `64`, and `--rate-mib` cannot exceed `resources.repair_mib_per_sec`. Multiple repair workers may cover non-overlapping ranges. `--progress` specifies an independent local progress file; reusing it requires matching signed config, slot range, tenant, and verify mode. Periodic scrubs should cover all slots from start to finish.
- Without `--once`, `zm-repair` loops every `resources.repair_interval_secs`. Reload the repair daemon after publishing a new config generation so it does not keep using the previous generation. The local dev script launches one repair process automatically. Avoid running concurrent repairs against the same slot. `--verify-only` checks parity and does not replace real repair or handoff reclamation. Checkpoints advance each storage node's local cutpoint and do not replace full-cluster backups.
- On volume loss, stop the affected node process, isolate the failed disk, and provision a fresh empty volume at the original path. Start the node with the active signed config, the same storage ID, and `--recover-volume`. Corrupted or recovering slots do not count toward read/write votes. Run `zm-repair --once`, re-verify, and run `preflight`. Reconstruction requires surviving primary replicas meeting the slot's read quorum `R` (for example, `fast` cannot rebuild lost history from only two survivors); if insufficient replicas remain, restore from an independent backup.
- Admin status field `ready` evaluates the entire storage fleet. Gateway `unavailable` lists slots currently unable to satisfy reads or writes. Even while service remains available, monitor `under_replicated`, pending object deletes, and replica parity. Storage metric `zerometrics_rpc_calls_total` counts outbound cluster RPCs initiated by storage and must remain `0` (OpenDAL backend calls are metered separately).

## Full-Cluster Backup and Restore

Run backups against a stable ring into a fresh archive path on a tool host with sufficient disk space. `zm-backup` drains ingest gateways, pins storage views, resumes ingest once all cutpoints and metadata are captured, and then encodes and verifies standalone archive files. If a complete barrier is not achieved, a process restarts, or archive verification fails, never treat partial files as a valid backup.

```bash
"${admin[@]}" preflight > "$root/before-backup.json"
backup=("$bin" --role zm-backup --node-id backup-a --config "$cfg" --config-public-key "$trust")
"${backup[@]}" --operation backup --archive /backup/zm-cut-001 --admin-timeout 2h > "$root/backup.json"
digest=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["sha256"])' "$root/backup.json")
"$bin" --role zm-backup --operation verify --archive /backup/zm-cut-001 --digest "$digest"
```

Store the returned `sha256` separately from the archive alongside the corresponding tenant and signed deployment configs. Restore into a new `cluster.id` with empty volumes and fresh state directories, preserving the same `virtual_slots` count and complete tenant set. Dictionaries, HA configuration, policies, states, tier boundaries, and monotonic auth/policy versions are preserved. Add top-level `restore_from: <sha256>` to the new genesis config and sign it. Run restore offline once on every active target storage host, replacing `--to` with each host's storage node ID:

```bash
"$bin" --role zm-backup --node-id backup-a --config fresh.yaml --config-public-key fresh.pub \
    --operation restore --to store-a --archive /backup/zm-cut-001 --digest "$digest"
```

Restoring onto an existing non-empty volume is rejected. After restore completes, start nodes normally without `--bootstrap`. All active storage nodes must come from the same archive; a partially restored cluster refuses business traffic even if read quorum would otherwise be met. Verify tenants, recovery point counts, queries, and replica parity, then publish a successor generation removing `restore_from` before making any topology changes.

## Routine Checks

On ingest HTTP 503, inspect configuration expiry, clock skew, majority witnesses, per-ring `W`, host and failure-domain constraints, free disk space, and synchronous flush errors. Failed writes may have committed partially—retry idempotently with the original samples. On query HTTP 503, check per-slot `R`, pinned views, cold-tier objects, and conflicts; see [Query Governance](queries.md). If cold objects or temporary handoff data remain unreclaimed for long periods, inspect full repair runs, retention grace periods, active snapshots, and GC progress. For upgrades and rollback, see the [Rolling Upgrade Guide](upgrade.md).

## v0.8.0 Dynamic Discovery, Online Autoscale Resharding, and Kubernetes Operator

### Dynamic Peer Discovery (`static` / `seeds` / `dns_srv`)

Configure `resources.discovery` with `mode: static | seeds | dns_srv`, `dns_service`, `seeds`, `poll_interval_ms`, and `lease_ttl_ms` to track live peer health (`joining` / `healthy` / `draining` / `unreachable`) and expose topology state under `discovery` on `GET /api/v1/status/cluster`.

### Minimal-Movement Online RF3 Resharding & Scale Control Plane

- **Minimal-Movement Placement**: Weighted rendezvous placement preserves RF3 and distinct host/zone constraints while moving only `~1/(N+1)` of slot replicas on scale-out (`N -> N+1`), evacuating only departing nodes on scale-in, and rejecting unsafe shrinks below RF3 or `min_zones`.
- **CLI & HTTP API**: Run end-to-end overlap dual-write, online slot migration, cutover, and retirement via `zm-ops --role zm-admin --operation scale-add|scale-remove|rebalance|scale-status`, or call `POST /api/v1/admin/cluster/scale` (`{"action":"add|remove|rebalance","nodes":[{"id","address","zone"}]}`) and monitor live progress via `reshard` / `autoscale` in `GET /api/v1/status/cluster`.

### Kubernetes Operator (`deploy/operator`)

`deploy/operator` ships a zero-external-dependency Go Kubernetes Operator managing the `ZeroMetricsCluster` CRD (`zerometrics.io/v1alpha1`):

- Reconciles Storage `StatefulSet`, Headless `Service` (for `dns_srv` discovery), stateless `zm-insert`/`zm-select` `Deployment`s, deterministically hashed `ConfigMap`s, and an optional `spec.agent`-managed `zeroagent` sharded `StatefulSet` auto-wired to `http://<cluster>-insert:8428/api/v1/write` with RW v2 + Zstd (see [ZeroAgent 0.8.0 Guide](zeroagent.md)).
- **Safe Reshard Gating**: On scale-out, waits for new storage pods to become `Ready` before invoking `POST /api/v1/admin/cluster/scale`; on scale-in, drains departing pods and polls `GET /api/v1/status/cluster` until the matching `operation_id` reports `reshard.phase == "completed"` before shrinking the `StatefulSet`—transient HTTP errors or stale statuses never trigger premature scale-in.
- **Zero-Restart Hot Reload**: When `spec.hotReload.enabled: true` and the `ConfigMap` hash changes, triggers live `POST /-/reload` across ready pods (including managed `zeroagent` pods) instead of destructive pod restarts.
