# ZeroMetrics 0.8.0 Multi-Tenancy and Tiered Storage Operations

Standalone deployments expose a single HTTP endpoint. In clusters, send Remote Write and OTLP traffic to `zm-insert`, and send PromQL, Remote Read, and tenant status queries to `zm-select`. **Cluster tenant changes go through signed configuration publication.** The standalone tenant management APIs below apply only to standalone instances and cannot mutate cluster configurations.

## Deployment Boundaries

- Initialize every deployment with a fresh directory, unique cluster identity, and independent backups. Configure `cluster_id` in standalone mode and `cluster.id` in clusters. Each tenant maintains its own dictionary, index, raw segments, Delta state, rollups, archive manifests, and quotas. Tenants share processes and storage nodes; deploy separate instances when physical isolation is required.
- `tenants` must define at least one tenant. Tenant IDs are canonical positive decimal strings up to `18446744073709551615` (`u64::MAX`) with no leading zeros, multiple values, or duplicates. Standalone deployments use a persistent online directory after initial bootstrap; clusters treat the full tenant list in the signed configuration as authoritative.
- Storage volumes must support file locks, atomic renames, and file/directory `fsync`. Standalone backups are stored in `node_resources.backup_dir`; cluster backups use the standalone `zm-backup` tool. Object store versioning, extra backups, and key lifecycles are managed by the operator.

## Identity and Permissions

HTTP requests supply a single `X-Scope-OrgID` header and `Authorization: Bearer <token>`. gRPC uses lowercase metadata keys `x-scope-orgid` and `authorization`. Metric labels such as `tenant_id` have no effect on tenant routing or ownership. Pure scalar queries, label enumeration, status endpoints, and diagnostics all require authorization. Health probes `/-/healthy` and `/-/ready` expose no tenant data.

**JWT Mode**: Clusters use EdDSA, where `auth.key_ref` points to a raw 32-byte Ed25519 public key. Individual tenants may specify an independent key via `authentication: {type: jwt, public_key: /keys/tenant101.pub}`. The publisher embeds the public key into the signed config, and gateways perform verification only. JWT signing keys, deployment signing keys, and internal mTLS certificates are completely separate. Standalone uses HS256, where `auth.key_ref` points to a shared secret of at least 32 bytes. Tokens must include non-empty `sub`, configured `iss` and `aud`, Unix-second `exp`, string `tenant`, numeric `auth_epoch`, and space-delimited `scope` (plus `nbf` when present). Keep node clocks synchronized. In production, a trusted token issuer should mint short-lived, single-tenant, least-privilege tokens, using distinct signing keys or audiences per cluster. Never distribute dev token scripts, signing keys, or `platform` tokens to workloads.

**Trusted Gateway mTLS Mode** uses the snippet below. Place `ca.crt`, `server.crt`, `server.key`, and `edge-a.crt` (matching `gateway_identity`) in `identity_dir`. The server verifies the certificate chain and pins the gateway leaf certificate. The edge gateway must strip any client-supplied internal headers, authenticate the caller, and then set the tenant header alongside `x-zm-subject`, `x-zm-scope`, `x-zm-auth-epoch`, and `x-zm-expiry` (Unix seconds). Ingress connections must use mutual TLS. Internal cluster node certificates remain managed separately under `transport`.

```yaml
auth:
  mode: trusted_gateway_mtls
  identity_dir: /etc/zerometrics/gateway
  gateway_identity: edge-a
```

Tenant CRUD, temporary grants, and per-tenant backups in the table below are standalone capabilities. In clusters, `platform` grants access to platform diagnostics and cluster status, while `operate` permits inspecting a tenant's own status, usage, and slow queries as well as canceling queries. Changing cluster configuration also requires publication privileges and the deployment signing key. Clusters expose only applicable status and data endpoints.

| Scope | Permitted Operations |
| --- | --- |
| `write` | Remote Write v1/v2, OTLP Metrics HTTP/gRPC |
| `read` | Instant and range PromQL queries, `/api/v1/format_query`, `/api/v1/parse_query`, Remote Read, metadata, labels (including `U__` UTF-8 decoding), series, and read-only compatibility probes |
| `temporary_read` | Queries only when both subject and temporary grant expiration match |
| `operate` | Read tenant directory, audit log, and usage; activate, set read-only, or freeze; inspect and cancel slow queries; trigger standalone checkpoints |
| `platform` | Create tenants, update full tenant config, revoke credentials, access platform metrics and cluster status |
| `archive` | Inspect object publication, verification, GC, and cache status |
| `grant` | Issue or revoke time-bounded read grants |
| `export` | Create standalone tenant backups or approve reading a source backup |
| `restore` | Restore an authorized backup into a new tenant |
| `delete` | Request deletion, cancel deletion, confirm permanent purge, and check deletion status |

`platform` does not imply `read` or `write`. Authentication failures return HTTP 401; authenticated requests with malformed tenant IDs return 400; unknown tenants, epoch mismatches, missing scopes, or blocked access return 403; quota exhaustion returns 429; unavailable directories, shards, or required objects return 503. Corresponding gRPC statuses are `UNAUTHENTICATED`, `INVALID_ARGUMENT`, `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED`, and `UNAVAILABLE`. Retries on 429 and 503 must honor caller deadlines.

## Cluster Tenant Publication

Starting from the [four-node config](../../examples/cluster.yaml), update the complete signing input and follow [Proposal, Planning, and Publication](cluster-publication.md). Keep routing unchanged and publish authorization or quota changes separately. Permission changes drain older writes and cancel in-flight queries, so query gateways may briefly return 503. Disconnected gateways refuse requests once their majority witness expires. Treat revocation as complete only after `completed` is `true`.

| Operation | Configuration Rules |
| --- | --- |
| Add tenant | Assign an unused ID; `auth_epoch`, `policy_version`, and `quota_version` start at `1` (default `1`) |
| Modify tenant | Increment `auth_epoch` by `1` on every change and reissue tokens. Also increment `policy_version` on policy/binding changes and `quota_version` on quota changes |
| Lifecycle state | Set `state` to `active`, `read_only`, or `frozen` (or toggle `enabled: true/false` for active vs. frozen) |
| Revocation | `cluster.revoked_subjects` applies cluster-wide; per-tenant `revoked_subjects` applies only to that tenant. Storage nodes also validate subject and epoch |
| Request deletion | Set `delete_after` in UTC Unix **milliseconds**, no earlier than signing time plus `node_resources.deletion_grace`. Business reads/writes stop immediately in that generation; policy, quota, and binding changes are forbidden while pending deletion |
| Cancel or purge | Before purge, remove `delete_after` and explicitly set the restored state. After the grace period expires with no retention hold, keep the original `delete_after` and set `purge: true`. Tombstones are preserved and IDs cannot be reused |

Track deletion progress via `GET /api/v1/status/deletion`. Check logical inaccessibility and physical completion separately; offline holders, undeleted remote objects, and standalone backups must all be tracked. `tier_since` for new tiers and `binding_history` for prior storage bindings are generated or validated by the signer from the previous configuration. Retain prior binding definitions and read access as long as historical objects remain referenced.

## Creating and Modifying Standalone Tenants

Run the commands below in OrbStack Linux using the short-lived credentials and `http://127.0.0.1:8428` endpoint from the [Quick Start](../../README.en.md).

Send JSON `POST` requests to `/api/v1/admin/tenant/<action>`. Every request requires a non-empty `reason` (at most 1,024 bytes). Creation uses an unused tenant ID and epoch `0`. Omitting `state` activates the tenant immediately, or you can create it in `creating` state and activate explicitly. The example below creates, activates, and inspects tenant `303`:

```bash
base=http://127.0.0.1:8428
auth=run/local/auth
admin="$base/api/v1/admin/tenant"
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 0
curl -fsS -H @"$auth/303.platform.headers" "$admin/create" \
  --json '{"reason":"project onboarding","tenant":{"id":"303","name":"example","state":"creating"}}'
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 1
curl -fsS -H @"$auth/303.operate.headers" "$admin/activate" --json '{"reason":"configuration verified"}'
python3 scripts/tenant_dev.py --dir "$auth" --tenant 303 --epoch 2
curl -fsS -H @"$auth/303.operate.headers" "$base/api/v1/status/tenant"
```

Creation advances `auth_epoch` to `1`, and every subsequent mutation requires tokens matching the newly returned epoch. Older credentials and read tickets invalidate immediately, and cache hits are re-verified against the new epoch. Epoch transitions release concurrency permits and queue reservations held by old requests, while consumption within the current rate window remains accounted. During transitions, the directory blocks new grants, drains barriers shard by shard, and then publishes the new record. On timeout, query actual directory epoch and state before retrying to avoid duplicate mutations. Tenants can still be frozen and credentials revoked even when object storage is unreachable.

| Action | Request & Effect |
| --- | --- |
| `update` | Submits a complete `tenant` definition preserving ID and state; omitted optional fields reset to defaults. Copy `data.record.tenant` from `status/tenant` before editing |
| `read-only`, `freeze`, `activate` | Transitions to read-only, frozen, or active. Freezing halts business reads/writes and destructive maintenance; read-only allows queries and background maintenance |
| `revoke` | Increments `auth_epoch` and clears all temporary read grants |
| `grant-read` | Also takes `subject` and absolute millisecond `expires_at_ms` (capped by `node_resources.max_temporary_read`, default `1h`). Issue a new-epoch `temporary_read` token to that subject instead of granting long-lived `read` |
| `revoke-read` | Also takes `subject`; immediately revokes that temporary grant and advances `auth_epoch` |
| `delete`, `cancel-delete`, `purge` | Marks pending deletion, cancels back to `frozen`, or initiates irreversible cleanup once past the grace period |

`policy_version`, `quota_version`, and storage binding version independently track policy, resource limits, and object locations. To change a tier's rules, storage type, or interval, add a new tier name while keeping the existing tier. New tiers may pass `effective_at_ms` (no later than now and aligned to every new tier's UTC window start; defaults to the latest common boundary) so earlier windows are not misrepresented as complete history. Already-sealed or expired ranges never reopen when relaxing `backfill_window`. See [Standalone Operations](operations.md#tiering-and-downsampling) for rollup semantics and backfill constraints.

## OpenDAL Storage Bindings

See the [complete example](../../examples/object-storage.yaml). Configure `object_stores`, `node_resources`, and `tenants` at the top level of standalone or cluster manifests. By default, data stays local. Every cold tier declares `storage: {type: object, evict_after: 7d}` and references a permitted `storage_binding` on the tenant. Raw segments opt in separately via `policy.raw_storage: {type: object, evict_after: 1d}`. `evict_after` must cover at least `backfill_window` and be shorter than any non-zero `raw_retention`. Local files are evicted only after upload, integrity verification, and local manifest publication succeed. Queries preserve full raw resolution.

- `service: fs` takes an absolute `root` path and is suited for functional testing (each cluster storage node can use its own filesystem). `service: s3` (alias `minio`), `gcs`, `azblob` (alias `azure`), `oss`, and `cos` require an existing bucket/container, region/endpoint as applicable, a `root` without a leading slash, and credential files (or zero-secret `credential_mode: ambient`; see [v0.8.0 Multi-Cloud Ambient IAM](#v080-multi-cloud-ambient-iam-and-oidcjwks-label-scoped-rbac)). Use HTTPS in production; HTTP in examples is strictly for isolated loopback labs.
- `credential_ref` points to write credentials; reads and deletes may specify separate `read_credential_ref` and `delete_credential_ref` files (falling back to `credential_ref` when omitted). Each file is JSON with string fields `access_key_id`, `secret_access_key`, and optional `session_token`, readable only by the service user. Rotate atomically while preserving read access to existing objects. `encryption_key_ref` supplies the S3 KMS key parameter. Never place plaintext secrets in YAML, logs, or CLI arguments.
- Empty `allowed_tenants` permits any tenant on the platform to use the binding; a non-empty array restricts it to listed IDs. Object prefixes are `<root>/<cluster_id>/tenants/<id>/shards/<shard>/` in standalone and `<root>/<cluster_id>/nodes/<node_id>/tenants/<id>/shards/<shard>/` in clusters, allowing multiple tenants to share one binding safely. Never nest one binding's prefix inside another binding's tenant tree.
- Read credentials need exact GET, Range GET, HEAD/stat, and object-version listing (for purge confirmation); write credentials need PUT/create; delete credentials need DELETE. Registering a new cold tier or changing destination probes create, read-back, stat, range read, delete, and backend-declared conditional create. If stat, full read, range read, or post-delete existence probes hit an OpenDAL-marked temporary error, ZeroMetrics sleeps 10 ms within the original deadline and retries that probe read once (not applied to conditional create, delete, business queries, or permanent errors). Clusters probe every voting storage node before publication. Initial bootstrap bindings are probed in the background; `--check-config` only validates local syntax.
- When changing bucket, root, region, endpoint, or KMS key, increment `version` and retain the old definition in `previous`. Standalone applies updates via `update`; clusters select `storage_binding_version` in the new config while incrementing `auth_epoch` and `policy_version`. Clusters allow each `cluster.storage_nodes[]` entry to carry its own physical `object_stores` definition while maintaining consistent logical binding names and versions. Keep old definitions and keys until old snapshots, historical objects, pending deletes, and related backups are confirmed clear.
- Each uploaded object packs individually checksummed compressed blocks and an index, while the primary manifest stores digests and immutable locations. Local rollups are not evicted before manifest publication. Corrupted objects can be reconstructed if a valid local copy remains; queries return 503 if no valid copy exists. Never configure bucket lifecycle rules shorter than database retention/GC. Each storage node uploads, verifies, and GCs its own objects independently—three replicas require roughly 3× object capacity. Still configure backend redundancy, backups, and incomplete multipart upload cleanup.

`GET /api/v1/status/archive` reports the tenant's tiers, watermarks, published objects, versions, caches, probe status, repairs, and errors. Clusters report per physical slot, expanding `replicas` for readable nodes and `replicaCount` for observed replicas. Check `raw.remoteOnly` and `raw.localBytes` to confirm raw block eviction. Monitor pending windows, pending deletes, `repairRequired`, `lastError`, `failures`, and cold-fetch bytes. Within the same `auth_epoch`, identical overlapping in-flight range downloads coalesce onto a single fetch (`joinedReads` counts coalesced waiters, `inFlightReads` tracks active ranges), aborting once the last reader leaves. Select downsampled resolution explicitly via `:zm:` metric names; raw queries respect raw retention even when rollups exist and never substitute approximations based on time span or Grafana step.

## High-Availability Scrape Deduplication

By default, all ingested series are stored independently. For dual-Prometheus setups, enable `ha` on the tenant with identical cluster labels and distinct replica labels:

```yaml
ha:
  cluster_label: cluster
  replica_label: __replica__
  failover_timeout: 30s
  max_clusters: 1024
```

**Clusters** accept writes from both scrapers, retaining raw scraper labels and metering them separately (`dedup_window` is an alias for `failover_timeout`). When both labels are non-empty, logical series in the same scrape group route to the same slot. Replica data merges by original identity first, then selects the earliest observed source per UTC-aligned event-time window (breaking ties by lexicographically smaller replica label), retaining all samples from the winning source within that window and stripping the replica label on output. Because a window may start before the selector start time, full selection context is fetched before trimming. Series missing either label are treated as regular series. Rollups follow the same source selection, and raw PromQL queries never switch automatically to downsampling tiers. HA projection cannot be altered in place on existing tenants.

**Standalone** Remote Write v1 and v2 select the active scraper replica prior to metering and routing. Persistent per-tenant, per-cluster leases allow a standby replica to take over after `failover_timeout` (`100ms` to `24h`; size to cover multiple scrape intervals plus normal network jitter). Accepted series keep the cluster label and strip the replica label; series missing either label ingest normally. Suppressed samples are reported via the `x-zerometrics-ha-dropped` header, and fully suppressed batches return 204. Inspect `haFailoversTotal` and `haDroppedSamplesTotal` in the usage ledger. This feature deduplicates scraper-side HA; physical storage replicas in clusters remain deduplicated by query and repair paths.

In standalone mode, `failover_timeout` starts when the node receives the candidate and elects it—prior to WAL `fsync` completion. If flush latency exceeds the timeout window, the next batch could switch back immediately after the prior write succeeds. Size the timeout for scrape interval, client retries, network jitter, and sync tail latency. Leases do not collapse two samples with different scrape timestamps into a single scrape.

## Quotas and Troubleshooting

All fields under `tenants[].quotas` are optional positive integers; omitting a field removes that tenant-specific cap while node and query-engine caps still apply. `GET /api/v1/status/usage` returns gateway queue state, configured limits, local quota ledgers, and storage usage across readable shards. `ledger` records only enabled quota meters—a zero on an unconfigured quota does not imply zero traffic. Fields starting with `nodeCache` under `shards[].objects` are node-scoped and must not be summed naively across shards. Cache, probe, archive, and gateway counters reset when processes or tenant instances reopen.

In clusters, `GET /api/v1/status/usage?local=true` returns usage only for the gateway handling the request; ingest gateways always return their local view. Group metrics by `gateway` and `generation`, scrape every gateway, and sum like counters without mixing generations or equating gateway ledgers with durable storage replica counts.

| Scope | Settings & Enforcement |
| --- | --- |
| Ingest | `samples_per_second`, `decoded_bytes_per_second`, `queued_bytes`. Metered on Snappy- or Zstd-decompressed Remote Write payloads, decompressed OTLP HTTP Protobufs, and canonical encoded lengths for decoded gRPC messages. Rate-limited per second; queued bytes release on completion or expiry |
| New series | `new_series_per_second` is divided across physical slots with remainder shares rotating each second. `registered_series` reserves fixed dictionary capacity per slot; existing series continue ingesting when full. Hot slots can hit their share before the aggregate budget |
| Query | Concurrency, queues, timeouts, ranges, points, response bytes, series, and memory—see [Query Governance](queries.md). Without queuing configured, excess concurrency rejects immediately. Explicit sample budgets bypass batch evaluation and result caching where per-sample metering cannot apply |
| Cold reads | `cold_read_mib_per_second`, `cold_read_bytes`, `cold_read_requests`, `cold_read_concurrency` (first two in MiB/s and bytes per request). Both index and data fetches count; compressed cache hits remain subject to decode budgets |
| Storage | `local_bytes`, `remote_bytes`, `temporary_bytes`. Reserved per shard; live remote objects and pending deletes are reported separately. Leave additional headroom for historical versions, rewrites, shared logs, and standalone backups |
| Archive & cache | `archive_mib_per_second`, `archive_concurrency`, `cache_bytes`. Shared per tenant on each node. Large objects may finish publishing before subsequent jobs wait for quota replenishment. Cache may borrow idle capacity, evicting over-quota entries first under contention |

Cluster `cluster.quota_strategy` defaults to `strict_static`, dividing ingest sample/byte/queue budgets across ingest gateways and query concurrency/queue/cold-read rates across query gateways (sorted by ID, remainders distributed sequentially; offline gateways never lend shares). `elastic_local` adds burst headroom via `cluster.burst_percent` on non-zero shares, allowing brief excursions above the aggregate cap. Per-request caps remain enforced locally on the handling gateway, and capacity limits are reserved per slot. Standalone uses a single persistent local ledger.

Node-level limits live under `node_resources`. Defaults: up to `4096` unpurged tenants (capacity reserved during create and restore), `minimum_free_mib` disk safety margin `256` MiB, archive concurrency `4`, cold-read concurrency `16`, `index_cache_mib` `256` MiB, `disk_cache_gib` `100` GiB (`index_cache_mib` and `disk_cache_gib` may be set to `0`), `archive_block_kib` `512`, `archive_target_mib` `256`, `archive_max_wait` `60s`, and `archive_range_kib` `4096` (set `0` to fetch block-by-block). `--no-zerolang` disables native kernels and `--no-batch-queries` disables batch evaluation independently.

## Standalone Backup and Restore

The APIs below apply only to standalone instances. For clusters, see [Full-Cluster Backup and Restore](cluster.md#full-cluster-backup-and-restore).

`POST /api/v1/admin/tenant/backup` pins source data inside the target tenant's write and maintenance barrier. The backup volume receives a digest-named directory containing `ROOT` (binding source identity and per-shard file digests) and `*.zmt` files holding dictionaries, samples, metadata, Delta boundaries, source order, and verified historical columns—requiring neither local WAL nor other tenants' data. Writes to the target tenant may block or return retryable errors during backup. Each internal grant is capped at 120 seconds and bounded by token expiry and request deadline; verify that large datasets complete within deadline before relying on online backups.

The example below backs up tenant `101` from `examples/standalone.yaml` and restores it into an unused tenant `404`. When restoring object-backed tiers, pass the full matching `policy` and assign a permitted target `storage_binding`. Headers are piped via stdin so the source token never appears in process arguments:

```bash
base=http://127.0.0.1:8428
auth=run/local/auth
admin="$base/api/v1/admin/tenant"
backup_id=$(curl -fsS -H @"$auth/101.export.headers" "$admin/backup" \
  --json '{"reason":"quarterly restore drill"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["data"]["backup_id"])')
python3 scripts/tenant_dev.py --dir "$auth" --tenant 404 --epoch 0
{
  cat "$auth/404.restore.headers"
  sed -n 's/^Authorization:/X-ZM-Source-Authorization:/p' "$auth/101.export.headers"
} | curl -fsS -H @- "$admin/restore" \
  --json "{\"reason\":\"restore drill\",\"backup_id\":\"$backup_id\",\"source_tenant\":\"101\",\"tenant\":{\"id\":\"404\",\"name\":\"restored\"}}"
python3 scripts/tenant_dev.py --dir "$auth" --tenant 404 --epoch 2
curl -fsS -H @"$auth/404.operate.headers" "$base/api/v1/status/tenant"
```

In trusted-gateway mode, pass source authorization via `x-zm-source-subject`, `x-zm-source-scope`, `x-zm-source-auth-epoch`, and `x-zm-source-expiry`. Initial target authorization uses epoch `0`; source and target are audited separately. Cross-mode migration between standalone and cluster is supported when no rollup tiers are configured; tenants with rollup tiers require the same deployment mode and matching policy. See [Data Migration](migration.md) for historical version boundaries. Always restore to a distinct target ID within the same directory. Once the target enters `creating`, retry only with the identical digest and target definition. Reads open only after all target shards verify dictionaries, routing, and objects, advancing to epoch `2`. On interruption, inspect `data.record.restoring`, permissions, free space, credentials, and object storage, then retry with identical parameters—never manually activate, edit directories, or swap live shard images.

Backups hold independent data copies. `independent: true` confirms independence from original object stores, though the backup volume itself should still reside in a separate failure domain. For full-cluster backup and isolated restore, see [Cluster Operations](cluster.md#full-cluster-backup-and-restore).

## Standalone Deletion Cancellation and Permanent Purge

1. Calling `delete` immediately blocks new business traffic and sets `delete_after` (default grace `node_resources.deletion_grace: 24h`). To abort, call `cancel-delete`, review, and then `activate`. Setting `retention_hold: true` blocks physical purge; cancel deletion, clear the hold via `update`, and re-request deletion.
2. Once past the grace period, explicitly authorize `purge`. Once `purge_started_at` is recorded, cleanup is irreversible. Background workers retry against registered references while preserving the tenant ID tombstone. `node_resources.gc_grace` defaults to `1h`; clusters additionally protect in-flight read tickets, migrations, snapshots, and backups.
3. Poll `GET /api/v1/status/deletion` with the new epoch's `delete` scope. `logicalInaccessible` confirms business access is cut off; `physicalComplete` turns `true` only after all managed locations confirm removal. `blockers` may list active grace timers, local WAL or pending remote deletes, open snapshots, offline nodes, provider object versions, or standalone tenant backups. Review `status/tenant` audit records for actor, timestamp, reason, and outcome.
4. Archive GC never silently deletes standalone backups. Unpublished staging directories left by crashes are swept by locked cleanup jobs. Handle backup retention, object-store versioning, and decommissioned volumes according to their own retention policies after verifying shared recovery chains. External copies, block snapshots, external keys, and off-system backups lie outside what live processes can confirm purged.

## v0.8.0 Multi-Cloud Ambient IAM and OIDC/JWKS Label-Scoped RBAC

### Multi-Cloud Object Storage with Ambient IAM (Zero Static Secrets)

`object_stores.<name>.service` now supports `fs`, `s3` (alias `minio`), `gcs`, `azblob` (alias `azure`), `oss` (Alibaba Cloud), and `cos` (Tencent Cloud). Setting `credential_mode: ambient` (aliases `iam`, `workload_identity`, `managed_identity`) authenticates natively via AWS IRSA/IMDSv2, GCP Workload Identity, Azure Managed Identity, Alibaba RRSA, or Tencent CAM without static credential files:

```yaml
object_stores:
  cloud_archive:
    service: gcs # or s3 / azblob / oss / cos
    bucket: prod-zerometrics
    root: archive
    credential_mode: ambient
```

### Enterprise OIDC/JWKS Auth and Zero-Bypass Label-Scoped RBAC

Configure `auth.mode: oidc` to verify asymmetric tokens (`RS256/384/512`, `ES256/384`, `EdDSA`) against cached `https://`, `http://`, or `file:///` JWKS endpoints (strictly rejecting `alg: none` and HMAC confusion attacks, with single-flight key rotation and unknown-`kid` storm throttling). Attach mandatory label constraints per role (AND within a role, OR across roles, fail-closed by default):

```yaml
auth:
  mode: oidc
  issuer: https://idp.example.com
  audience: zerometrics
  jwks_url: https://idp.example.com/.well-known/jwks.json
  roles_claim: realm_access.roles
  rbac_roles:
    team_a_ro:
      actions: [read]
      label_selectors:
        - 'namespace="team-a"'
        - 'service=~"pay-.*"'
```

Label constraints are injected into every PromQL AST selector **before** `RangeCache` and `ShiftPrefix` lookup/storage (isolated by a canonical domain-separated `rbac_scope_hash` to prevent cross-scope cache leakage) and enforced uniformly across `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/{name}/values`, `/api/v1/metadata`, `/api/v1/query_exemplars`, `/api/v1/read` (Remote Read), and label-restricted Remote Write/OTLP write paths. Label-scoped principals are denied (`403 Forbidden`) on non-filterable tenant/platform admin endpoints (`status/tsdb`, `status/config`, `/-/reload`, `admin/cluster/scale`, etc.). Roles and JWKS settings hot-reload via `POST /-/reload` or `SIGHUP`.
