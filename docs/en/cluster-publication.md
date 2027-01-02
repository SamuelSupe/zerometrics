# ZeroMetrics 0.8.1 Fault Isolation and Online Changes

**To maintain 3-way synchronous durability even when any single storage node fails, use `all` and verify `w3_single_failure_slots == virtual_slots`.** The [four-node example](../../examples/cluster.yaml) below is for local walkthroughs; production hosts must have genuinely independent addresses, disks, and failure domains. Normal publication, isolation, and scaling never downgrade write acknowledgment guarantees.

> **Tip (Online Autoscale Coordinator)**: In addition to the manual two-step dual-write procedure below, ZeroMetrics (since v0.8.0) provides an automated minimal-movement RF3 resharding control plane (`zm-ops --role zm-admin --operation scale-add|scale-remove|rebalance|scale-status`, `POST /api/v1/admin/cluster/scale`, and Kubernetes Operator scale-in gating) built directly atop the same dual-write → verify → cutover → retire state machine with RAII execution-lock protection; see [Cluster Operations](cluster.md#dynamic-discovery-online-autoscale-resharding-and-kubernetes-operator).

| Scenario | Action | Required Invariants |
| --- | --- | --- |
| One retained member is offline | Publish normally and inspect JSON `isolated` | Both previous and next storage sets maintain strict majorities; all newly joining and formally retiring members are reachable |
| Known-faulty member is still reachable | Pass `--isolate store-d,select-b` during `publish` | Every isolated identity must exist in both previous and next generations |
| No member may be skipped | Pass `--require-all` (mutually exclusive with `--isolate`) | Any unreachable member aborts the publication |
| Online scaling / rebalancing | Publish a dual-write generation first, then publish the target stable generation | `plan` reports `rolling: true`, and per-slot historical and live write coverage holds |
| Publisher crashes, loses network, or times out | Re-run `publish` with the exact same parent config, proposal, and output receipt path | Preserve signing files, node state dirs, and receipts to resume within proposal validity. Once votes are persisted, never sign a conflicting proposal |
| Isolated member returns online | Catch up generation by generation using every completed receipt, then run repair | Expired intermediate receipts are only for catch-up and cannot serve business traffic |

## Check Availability First

`zm-admin --operation status` evaluates `ready` across the entire storage fleet, which is stricter than any single gateway. `preflight` exits non-zero whenever fleet-wide checks fail. `/-/healthy` only reports process liveness. Load balancers should probe each gateway's own `/-/ready`, and during incidents operators should also sample real writes and queries. Storage nodes without witness quorum also reject platform-token `/metrics` and `/api/v1/status/cluster`; operators can still use mTLS management endpoints for catch-up. Missing required coverage for any slot may return HTTP 503.

- With three hosts across three failure domains, losing one storage node breaks W3 because no fourth eligible node exists. Four nodes across four domains or six nodes evenly spread across three domains provide a valid handoff candidate for every primary owner. Nodes marked `standby: true` do not count as writable nodes. Check both rings whenever old and new rings coexist.
- Slots with a handoff candidate read from two primary replicas (`R = 2`). Handoff replicas participate in durability and repair but never substitute for query read votes. If two primary owners fail simultaneously, two handoff copies cannot be combined to form three votes even if more than three hosts remain up. See [Read/Write Intersection Conditions](cluster-design.md#durability-and-visibility).
- Each gateway obtains a strict-majority witness from storage nodes on its active config, valid for 4 seconds measured from when the probe was **initiated**. Gateways and storage enforce both a monotonic-clock deadline and the absolute expiry stamped at grant time, whichever comes first. Host sleep does not extend remaining time, nor can delayed replies extend an expired lease. During publication, the publisher closes old read/write paths first and waits for prior grants to expire on isolation—plus configured clock skew tolerance when isolating storage. A bounded window exists right after a partition; `completed: true` certifies that the barrier finished. An incomplete receipt can only be resumed by the publisher to advance already-voted members; fresh state directories cannot boot from it, and mounted config files must not be switched early. Original processes that persisted switch progress can still restart cleanly and resume.
- Network timeouts and disconnects trigger re-probing. Signature, version, binding, or local checksum mismatches must be investigated—never treat business rejections as valid votes. Unreachable members need not be removed from configuration immediately; leave their identity and fixed shares intact, catch them up once restored, and drain formally afterward.

### Cold Restarts and Resuming Publications

Changing tenants, permissions, or storage bindings may require storage nodes to reopen data volumes. Management ports come online only after WAL and relevant OpenDAL state replay complete. New publications still require storage majorities in both generations. When resuming an incomplete cold-switch receipt before the storage majority finishes restarting, the publisher re-probes within `--admin-timeout` and recounts votes fresh on each round—automatic isolation never stitches together online nodes from different rounds into a synthetic majority. Once the majority recovers, lagging minority nodes still undergo independent reachability checks.

Size `--admin-timeout` generously for WAL replay, in-flight draining, and prior grant expiration. If publication times out, preserve the original proposal, parent config, and incomplete receipt, and retry with the exact same paths—never edit `completed` manually. `--require-all` errors immediately on any absent member. Rolling placement-only changes do not perform cold restarts.

## Walkthrough: Online Weight Adjustment

From the default cluster launched in [Cluster Operations](cluster.md#local-walkthrough), open a second OrbStack terminal in the same working directory with the same `ZM_BIN` and PyYAML-enabled `ZM_PYTHON`. This drill increases `store-d`'s placement weight from the default `100` to `200`, keeping the previous ring for dual writes. Use distinct filenames per round and archive every completed generation.

```bash
bin=${ZM_BIN:-./zerometrics}
py=${ZM_PYTHON:-python3}
root=run/v05/cluster
trust="$root/deployment.pub"
key="$root/publisher.der"
test -f "$root/genesis.active" || cp "$root/deployment.yaml" "$root/genesis.active"
current="$root/genesis.active"

"$py" - "$root" <<'PY'
from pathlib import Path
import sys
import yaml
root = Path(sys.argv[1])
doc = yaml.safe_load(Path("examples/cluster.yaml").read_text())
layout = doc["cluster"]
previous = {n["id"]: n.get("weight", 100) for n in layout["storage_nodes"]}
for node in layout["storage_nodes"]:
    if node["id"] == "store-d":
        node["weight"] = 200
(root/"stable.input").write_text(yaml.safe_dump(doc, sort_keys=False))
layout["routing"]["previous"] = previous
(root/"dual.input").write_text(yaml.safe_dump(doc, sort_keys=False))
PY

admin=("$bin" --role zm-admin --config-public-key "$trust")
prepare_change() {
    local phase=$1
    "${admin[@]}" --operation sign --config "$root/$phase.input" \
        --previous-config "$current" --signing-key "$key" --output "$root/$phase.proposal"
    "${admin[@]}" --operation plan --node-id admin-a --config "$current" \
        --next-config "$root/$phase.proposal"
}
publish_change() {
    local phase=$1
    shift
    "${admin[@]}" --operation publish --node-id admin-a --config "$current" \
        --next-config "$root/$phase.proposal" --signing-key "$key" \
        --output "$root/$phase.active" --jobs 4 --admin-timeout 10m "$@"
}
prepare_change dual
```

Inspect `moved_slots`, `dual_write`, `rolling`, and `w3_single_failure_slots` in the plan output. Both `dual_write` and `rolling` should be `true`, and all 256 slots in the four-node example should report single-failure W3 protection. Verify each `publish_change` succeeds with `completed: true` before advancing (this walkthrough assumes `isolated` is empty). The `stable` plan should report `coverage_required: true`, and its final receipt should carry `coverage_digest`.

```bash
publish_change dual
current="$root/dual.active"
prepare_change stable
publish_change stable
current="$root/stable.active"
"${admin[@]}" --operation preflight --node-id admin-a --config "$current" > "$root/preflight.json"
cp "$current" "$root/deployment.new"
mv "$root/deployment.new" "$root/deployment.yaml"
```

`publish` activates members directly over internal mTLS. Those final two lines only update the local mounted config in the dev walkthrough. On multi-host deployments, distribute the **completed receipt**, atomically replace each host's mounted config, and reload or invoke `zm-repair` with the latest config. `deployment.pub` remains the original trust anchor. Archive `genesis.active`, `dual.active`, and `stable.active` (plus every proposal in production) so offline members can catch up across generations. Signatures default to 1-day validity (`cluster.lease_seconds` up to 7 days from signing time); renew the current layout before expiry using the same publication workflow.

## Scaling Out, Scaling In, and Range Splits

1. **Scale out**: Prepare the new node's dedicated data directory, certificates, and trusted address. Add it to `cluster.storage_nodes` with a unique ID, real failure domain, and weight. Record the original weights of **all previously active nodes** under `cluster.routing.previous` (the signer automatically records the prior range count). Already-registered standby nodes simply drop `standby: true`.
2. For a brand-new storage identity, launch it initially with the dual-write proposal, parent config, and `--join` (adjust paths and node IDs to match your proposal). Before activation it participates only in management RPCs; omit `--join` on all subsequent restarts after successful initialization:

```bash
"$bin" --role zm-storage --node-id store-e --config "$root/dual.proposal" \
    --config-public-key "$trust" --previous-config "$current" --join \
    --http-addr 127.0.0.1:9434
```

3. Activate the dual-write generation. Queries continue reading from the old ring. You may run `zm-repair` ahead of time to reduce backfill work during cutover. Next, remove `routing.previous` and sign the target stable generation. `publish` re-verifies pinned historical cutpoints, backfills diffs, validates write targets, and signs the coverage digest. If any slot lacks required history, remain in dual-write, restore sufficient sources, and retry the same proposal.
4. **Scale in**: Retain the departing node ID in the target config with `standby: true`, following the same dual-write then stable two-step flow. Monitor the node's `slots`, `pending_deletes`, and `pending_purges`. Once old readers exit and background reclamation finishes, remove the node from `storage_nodes` in a third separate publication. Verify `unconfirmed_retirements` is empty and confirm the old process has exited before wiping its volume. Always keep at least three active storage nodes (scaling down to three forfeits dynamic handoff protection).
5. **Split or merge ranges**: Adjust `routing.ranges` (any power of two `<= virtual_slots`) to split or merge equal-width slot ranges without changing `virtual_slots`, using the exact same dual-write procedure. Never bundle auth, quota, or resource edits into a topology change—publish those separately. Non-rolling publications briefly block new requests, drain older writes, and cancel in-flight queries (including across other tenants); interrupted queries may receive HTTP 503 and should retry once the new generation is active.

## Catching Up After Isolation

Suppose `store-d` was isolated across both publications above. Start it with its original volume, state directory, and initial config so its management endpoint becomes reachable. Never bypass version protection by deleting state files, re-running `--bootstrap`, or copying another node's volume. Run catch-up with the original trust anchor and each completed receipt in order:

```bash
"${admin[@]}" --operation catch-up --node-id admin-a --to store-d \
    --config "$root/genesis.active" --next-config "$root/dual.active"
"${admin[@]}" --operation catch-up --node-id admin-a --to store-d \
    --config "$root/dual.active" --next-config "$root/stable.active"
"$bin" --role zm-repair --node-id repair-a --config "$root/stable.active" \
    --config-public-key "$trust" --once --jobs 4
"${admin[@]}" --operation preflight --node-id admin-a --config "$root/stable.active"
```

Replay only missing generations. Alternatively, you can atomically deliver each completed receipt signed for that member one generation at a time, confirming each transition before applying the next. `isolated_at_publication` is a historical record and does not mean the member is still offline; judge recovery by live member status, gateway readiness, real reads/writes, and repair verification.

Monitor `zerometrics_handoff_sent_total` on ingest gateways and `zerometrics_handoff_received_total`, `zerometrics_handoff_committed_total`, and `zerometrics_handoff_retired_total` on storage nodes (tracking received, persisted-and-applied handoff write groups, and retired slots respectively). Commit counters include idempotent retries and are not unique sample counts. Keep repair running and wait for two full re-verifications plus `handoff_grace_secs` to confirm primary and handoff copies are reconciled cleanly—never delete handoff WAL files manually.
