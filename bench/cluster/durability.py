"""Evidence from each ingress and each storage process, independent of HTTP ACKs."""


def flush_interval(report):
    # Earlier diagnostics used a misleading field name. The configured
    # interval does not bound device latency or the time to drain RF3.
    if "configured_flush_interval_s" in report:
        return report["configured_flush_interval_s"]
    return report["guaranteed_flush_interval_s"]


def reference_drained(row, expected):
    nodes = row["counters"]
    sent = 0
    for n in range(2):
        ingress = nodes[f"insert-{n}"]
        if any(v for k, v in ingress.items() if k.startswith(
                ("vm_rpc_rows_pending", "vm_rpc_rows_dropped", "vm_rpc_rows_incompletely_replicated"))):
            return False
        sent += ingress.get("vm_rpc_rows_sent_total", 0)
    if sent != 3*expected:
        return False
    for n in range(3):
        store = nodes[f"store-{n}"]
        if (store.get("vm_rows_received_by_storage_total") != expected
                or store.get("vm_rows_added_to_storage_total") != expected
                or store.get("vm_rows_ignored_total") or store.get("vm_pending_rows")
                or store["storage_rows_inmemory"] != 0
                or store["storage_rows_small"] + store["storage_rows_big"] != expected):
            return False
    return True


def async_drained(row, expected, *, disk=True):
    # Each sender has the same schedule at every drain barrier. Reconcile
    # tenant-scoped application counters independently of the shared queue.
    if "applied_by_tenant" in row:
        if row["applied_by_tenant"] != {"101": expected//2, "202": expected//2} or expected % 2:
            return False
    nodes = row["async_progress"]
    assert set(nodes) == {"insert-0", "insert-1", "store-0", "store-1", "store-2"}
    accepted = 0
    for name, item in nodes.items():
        if name.startswith("insert-"):
            if (item["async_pending_requests"] or item["async_pending_samples"]
                    or item["async_failed_requests_total"] or item["async_failed_samples_total"]
                    or item["async_accepted_samples_total"] != item["async_applied_samples_total"]):
                return False
            accepted += item["async_applied_samples_total"]
        elif disk:
            flushed = item["storage_wal_flushed_entries_total"]
            if (item["storage_wal_pending_entries"] or item["storage_wal_pending_bytes"]
                    or item["storage_wal_pending_since_ms"]
                    or not 0 < flushed == item["storage_wal_buffered_entries_total"]):
                return False
    return accepted == row["samples_inserted_total"] == expected and row["write_queue_bytes"] == 0
