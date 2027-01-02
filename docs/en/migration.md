# ZeroMetrics 0.8.1 Data Import, Export, and Recovery

ZeroMetrics `>= v0.7.0` standalone instances and v6 clusters guarantee permanent in-place on-disk upgrade compatibility (`MINI`/`MIN2` dual-read and transparent compaction upgrade; see [Storage Upgrade Compatibility](upgrade.md) and [AGENTS.md](../../AGENTS.md)). When migrating from v0.5 or earlier releases, re-placing across cluster topologies, or moving historical samples across systems, initialize fresh identities and empty volumes using the channels below and keep the source system intact until independent verification succeeds.

| Goal | Data Path | Scope |
| --- | --- | --- |
| v6 cluster disaster recovery and re-placement | [Full-Cluster Backup and Restore](cluster.md#full-cluster-backup-and-restore) | Uses `zm-backup` with the same virtual slot count and full tenant set, independently verifying SHA-256 and restore origin |
| Independent copy of a standalone tenant | [Standalone Backup and Restore](tenancy.md#standalone-backup-and-restore) | Standalone management API; requires an unused target ID and compatible policy |
| Cross-system migration of queryable samples | `zmmigrate` windowed transfer via Remote Read and Remote Write v2 | Does not preserve raw Delta events or tenant policies; not a full native backup |

After restoring a cluster, verify representative raw samples, cumulative baselines, histograms, metric metadata, and cold-tier data for every tenant. Before replaying writes that arrived after the backup cutpoint, confirm that the source retains the needed event history and that the target `backfill_window` covers the required time span.

## Large-Scale Historical Migration

Release packages include `zmmigrate`. To build from source inside OrbStack Linux:

```bash
mkdir -p "$HOME/.local/bin"
(cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$HOME/.local/bin/zmmigrate" ./cmd/zmmigrate)
tool="$HOME/.local/bin/zmmigrate"
```

The example below exports tenant `101` from a cluster query gateway and imports it into tenant `202` on another cluster's ingest gateway. Determine the time bounds, the target tenant's allowed `backfill_window`, logical retention, and quotas beforehand. Replace placeholders with your real token files and millisecond bounds. Token files contain only the raw bearer token and are re-read per request, so rotating credentials does not modify the archive.

```bash
tool=${tool:-./zmmigrate}
dir=/backup/metrics-export-001
"$tool" export -dir "$dir" -url http://127.0.0.1:8429/api/v1/read \
  -tenant 101 -token-file /secure/source-read.token \
  -start-ms 1782864000000 -end-ms 1782950399999 -window 30m \
  -match '__name__=~.+' -match 'job=api' -max-part-mib 32
```

Store the JSON output's `digest` separately. `zmmigrate` writes each window to disk, appends and syncs `parts.jsonl`, and publishes `manifest.json` only after all parts complete and pass continuity checks. Timestamps are inclusive Unix milliseconds. Multiple `-match` flags intersect and support `=`, `!=`, `=~`, and `!~`. Split the time window if a single response exceeds limits; if a single millisecond still overflows, partition into disjoint label-selector jobs. Successive source windows do not share one global snapshot, so pin a cutoff and catch up newly arriving history separately.

```bash
pin=$(cat /secure/metrics-export-001.sha256)
"$tool" verify -dir "$dir" -digest "$pin"
"$tool" import -dir "$dir" -digest "$pin" -url http://127.0.0.1:18428/api/v1/write \
  -tenant 202 -token-file /secure/target-write.token \
  -batch-samples 10000 -batch-bytes 4194304 -samples-per-second 10000
```

- `verify` validates the manifest, index, time range, sample counts, and data digests locally. `import` performs a full verification pass before sending the first batch—never replace archive files during an import. Pass an appropriately sized `-max-part-mib` when working with non-default large parts.
- Run at most one job per archive directory at a time. Repeating an identical export plan resumes from the last synced window, and imports resume per target and checkpointed progress. If a batch persisted partially before a lost ACK, replay may occur, so the target must accept idempotent retries for identical samples. `-timeout` and `-retries` govern per-request timeout and transient retry counts.
- This channel preserves visible float samples, Stale NaN, and native histograms; reading Delta series yields their cumulative representation. It does not migrate tenant policies, raw Delta interval boundaries, auth epochs, audit logs, metadata, or internal rollup provenance—never mix raw Delta increments from another channel onto the same series.
- After import completes, check window counts, total samples, boundary points, representative `rate()` and histogram queries, and perform both resume-replay and post-restart verification.
