# ZeroMetrics v0.7.0+ Storage Upgrade Compatibility & Cluster Rolling Upgrades

## Permanent On-Disk Storage Compatibility Guarantee (v0.7.0+ Onward)

Starting with **v0.7.0**, every future ZeroMetrics release permanently guarantees seamless in-place on-disk read compatibility for all storage artifacts written by prior released versions (`>= v0.7.0`):

- **Immutable Segments (`ZMSEG007`+)**: Readers transparently handle both legacy v0.7.0 `MINI` (`0x4D49_4E49`, up to 16 points/series) and newer `MIN2` (`0x4D49_4E32`, up to 64 points/series, 512 B per-series budget) MiniBlock pages alongside Standard column pages, clustered/unclustered indexes, and LZ4/Zstd compressed pages.
- **Transparent Compaction Upgrade**: New checkpoints and writes emit `MIN2`, while background L0->L1 and leveled compaction transparently re-encode legacy `MINI` segments into `MIN2` without downtime, manual migration, or data loss.
- **Full Auxiliary & Metadata Compatibility**: `MANIFEST` (format v3+), `series.log`, `postings.idx` (`ZMPS0003`+ lazy-mmap postings and trigram snapshots), `wal-*.log`, `latest-*.idx` (`ZMLAST03`+), rollup/boundary segments, and exemplar snapshots (`exemplars.bin`, `ZMEX0001`+) remain backward-readable across upgrades.
- **Automated Golden Binary Upgrade Gate**: Every storage format change must pass `crates/zm-storage/src/storage/tests/upgrade_compat.rs`, verifying live open, bit-exact queries, new writes, compaction upgrade, and clean restart parity (codified permanently in [AGENTS.md](../../AGENTS.md)).

### `v0.7.0 / v0.8.0 / v0.8.1 → v0.8.2` Upgrade Checklist

- **Seamless In-Place Upgrade**: v0.8.2 opens v0.7.0, v0.8.0, and v0.8.1 standalone `data_dir`s and cluster volumes directly, reading both `MINI` and `MIN2` pages losslessly and upgrading legacy segments during background compaction (v0.8.2's new `MIN2` byte-plane transpose and `SCALED_DOD` Zerolang SIMD leaves are 100% 0-ULP bit-for-bit identical to existing on-disk layouts, requiring zero offline migration; leveled compaction also consolidates overlapping `late` segments); `exemplars.bin` (`ZMEX0001`) initializes atomically on the first exemplar checkpoint and degrades safely to empty if missing or corrupt.
- **Optional ZeroAgent 0.8.2 Pairing**: Deploy [ZeroAgent 0.8.2](zeroagent.md) (featuring ZeroAgent's first Zerolang SIMD parser acceleration) with default `protocol: v2` and `compression: zstd` against ZeroMetrics 0.8.2 (any legacy Snappy-only receiver returning HTTP 415 triggers automatic zero-loss `Zstd → Snappy` fallback).

Standalone instances upgrading from `>= v0.7.0` can drain traffic, stop the previous binary, install the new binary, and start directly on the existing `data_dir`. Versions 0.5 and earlier still require [Data Migration](migration.md).

## Cluster Rolling Upgrades and Rollback

`scripts/cluster_upgrade.py` orchestrates rolling transitions between two compatible `v0.7.0+` builds sharing the same architecture, layout, and protocol v6. Actual binary replacement and service restarts are performed by an operator-supplied executable hook. Versions 0.5 and earlier cannot upgrade in place; see [Data Migration](migration.md).

## Preparation

1. Stage two immutable binaries using the same deployment config and admin credentials. Verify SHA-256 digests for both release archives and retain the previous archive plus an independent data backup. Requires Python 3.11+.
2. Both builds must report identical cluster ID, layout, nodes, architecture, replication mode, protocol version (`6`), and cluster volume format version (`6`), while local/replica storage engines maintain full `>= v0.7.0` on-disk read compatibility. The candidate version cannot decrease; different builds of the same version are allowed. You cannot simulate an upgrade using the exact same file.
3. Recover any failed members first and let migrations, backups, restores, and deletions finish. Ensure signature validity spans the full maintenance window. `all` maintains W3 during single-node restarts only when complete dynamic handoff coverage is present; `async` requires 3 background applies, and `fast` queries require all 3 primary replicas. The upgrade script never alters `W`, `R`, or flush modes.
4. The hook must drain traffic from the target node, replace the binary atomically, and restart only the named service with its existing identity, config, volume, and launch flags (never `--bootstrap`). Exit only after the service reports ready. The hook must be idempotent when invoked on an already-stopped node.

| Invocation | Hook Contract |
| --- | --- |
| `hook status NODE` | Outputs a single JSON object, e.g., `{"node":"store-a","ready":true,"sha256":"..."}`, reporting the running binary digest and readiness. An optional stopped repair service may return `{"node":"store-d","active":false}` |
| `hook install NODE ABSOLUTE_BINARY_PATH` | Installs the referenced binary, restarts the node, and waits for readiness. Leave stdout empty or JSON-only, write progress to stderr, and exit non-zero on failure |

Never write deployment keys into state files or CLI arguments. Scope hook execution permissions strictly to the declared cluster and services. The script requires reliable local file locks, atomic renames, and directory `fsync`.

## Async Persistence

`write_mode` is part of volume layout validation. Existing synchronous volumes retain their mode and `policy.wal: sync` on upgrade, and default `quorum` semantics remain unchanged. Adopting `async` requires every role to support it on freshly bootstrapped volumes, migrating data via export/import and verification as needed. Never edit `write_mode` on an existing volume, delete identity files, or re-bootstrap to bypass validation. Before upgrading an async cluster, drain ingest gateways and storage buffers per [Async Writes](cluster-design.md#async-writes) and confirm zero new failures or pending replications.

## Grouped Log

`grouped_log` defaults to off. `indexed_log`, `grouped_log`, `cluster.write_mode`, virtual slot count, failure-domain constraints, and global storage policies all participate in v6 layout validation. Finalize these options before initial volume creation and keep them unchanged across rolling binary upgrades. Changing layout requires fresh volumes; verify data via [Full-Cluster Backup and Restore](cluster.md#full-cluster-backup-and-restore) where compatible.

When both `indexed_log` and `grouped_log` are enabled, gateways can reference labels already known to storage. Restarting clears in-memory reference caches; whenever a receiver lacks a dictionary entry, gateways automatically resend full labels.

## Preflight and Execution

```bash
args=(--config /etc/zerometrics/cluster.yaml --admin admin-a
      --current /opt/zm/previous/zerometrics --candidate /opt/zm/next/zerometrics
      --hook /opt/zm/bin/service-hook --state /var/lib/zm-ops/roll-001.json
      --timeout 1800)
python3 scripts/cluster_upgrade.py "${args[@]}"
python3 scripts/cluster_upgrade.py "${args[@]}" --apply
```

`--config` points to the currently active signed configuration, with its sibling `.pub` file as the trust anchor. Running without `--apply` generates the plan and runs preflight checks. `--apply` initializes a fresh state file, repairs any existing drift first, replaces storage nodes sequentially in sorted ID order—verifying binary digest, signed generation, health, and RF3 repair parity after each node—and then updates gateways and active repair daemons.

The upgrade script and `zm-admin publish` contend for an exclusive lock on the **same local deployment file**; this lock does not span hosts or copied config files. Use a single deployment pipeline and never run concurrent signed publications or backups during an upgrade. Every step re-validates the config, active generation, routing, and storage majority. `--timeout` sets the per-step timeout in seconds (`15` to `86,400`); hooks should also enforce timeouts and idempotency.

## Rollback

If installation or readiness fails, rollback restores nodes in reverse order starting from the most recently touched node. If the current node remains unreachable, the config or binary digest changed unexpectedly, or storage majority cannot confirm the generation, the script halts further changes. Restore the affected node first, then re-run with the original state file, arguments, and binaries:

```bash
python3 scripts/cluster_upgrade.py "${args[@]}" --rollback
```

When explicitly rolling back a completed upgrade, the script checks the live binary on every node to guard against stale state files. Once `phase` reaches `completed` or `rolled-back`, run admin preflight checks. Rollback reverts only binaries—it never undoes committed business writes.
