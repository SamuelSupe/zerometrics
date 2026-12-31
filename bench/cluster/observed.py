"""Summarize available mixed-run evidence, including incomplete diagnostic trials.

Recheck reported passes against the original sender sidecars. Qualification of
a single trial is independent of the requested performance target or speedup.
"""
import argparse
from datetime import datetime
import json
import math
from pathlib import Path
import re

if __package__:
    from .check_tiered import write_stages
    from .compare import check, verified_reference
else:
    from check_tiered import write_stages
    from compare import check, verified_reference


def accounting(r):
    totals = {}
    for t, first in r["before"].items():
        last, usage = r["after"][t], r["ledgers"][t]
        result = {}
        for metric, approved, billed in (("requests", "approvedRequests", "chargedRequestsTotal"),
                                          ("downloadedBytes", "approvedBytes", "chargedColdBytesTotal")):
            physical = last[metric] - first[metric]
            result[metric] = dict(physical=physical, charged=usage[billed], excess=usage[billed]-physical)
            if approved in first and approved in last:
                result[metric]["approved"] = last[approved]-first[approved]
        totals[t] = result
    return totals


def service_totals(row, field):
    return sum(p[field] for p in row["processes"].values())


def hot_windows(path, loads):
    # Each sender indexes query latencies by scheduled wave and then panel.
    # A repeated range need not be a cache hit (a backfill may invalidate it).
    groups = {"new_range": [], "repeated_range": []}
    for tenant, load in loads.items():
        if not load["dense"] or load["query"]["failures"]:
            return None
        source = path.with_suffix(f".{tenant}.json")
        if not source.exists():
            return None
        latencies = json.loads(source.read_bytes())["query_latency_us"]
        width, period = load["panels"], load["query_period_ms"]
        if len(latencies) != width*load["duration"]*1000//period or not all(latencies):
            return None
        previous = None
        for wave, first in enumerate(range(0, len(latencies), width)):
            end = (load["start_ms"]//1000 + load["warm"] + wave*period//1000 - 15)//30
            groups["repeated_range" if end == previous else "new_range"].extend(latencies[first:first+width])
            previous = end
    return {k: dict(queries=len(v), p50_ms=sorted(v)[math.ceil(len(v)/2)-1]/1000,
                    p99_ms=sorted(v)[math.ceil(len(v)*0.99)-1]/1000) for k, v in groups.items() if v}


def write_timing(path, tenants):
    groups = {}
    for tenant in tenants:
        sent = json.loads(path.with_suffix(f".{tenant}.json").read_bytes())
        if "write_wakeup_latency_us" not in sent:
            return None
        for name, values in write_stages(sent).items():
            groups.setdefault(name, []).extend(values)
    for values in groups.values():
        values.sort()
    return {k: {f"p{p}_ms": v[math.ceil(p*len(v)/100)-1]/1000 for p in (50, 95, 99)}
            for k, v in groups.items()}


def quota_stalls(path, report):
    """Correlate scheduled requests with slow operations on the same guest clock."""
    phases = path.with_suffix(".phases.log")
    if not phases.exists():
        return None
    start = report["barrier"]["measured_start_ms"]
    busy, ledger, journals = set(), [], []
    with phases.open() as log:
        for row in log:
            quota = "slow quota group" in row
            if not quota and "slow journal barrier" not in row:
                continue
            end_ms = datetime.fromisoformat(row.split()[1]).timestamp()*1000 - start
            ms = {k: int(v) for k, v in re.findall(r"(queue_ms|work_ms|persist_ms|apply_ms)=(\d+)", row)}
            if not quota:
                # The journal event is logged after applying the entries.
                # A long apply is not evidence of a long persistence phase.
                end_ms -= ms["apply_ms"]
                if ms["persist_ms"] >= 50:
                    journals.append((end_ms-ms["persist_ms"], end_ms))
                continue
            if not 0 <= end_ms <= report["duration"]*1000:
                continue
            first_ms = end_ms - ms["queue_ms"] - ms["work_ms"]
            busy.update(range(math.floor(first_ms/10), math.floor(end_ms/10)+1))
            ledger.append((first_ms, end_ms))
    counts = {}
    tail = dict(requests=0, ledger_overlap=0, journal_overlap=0, both=0)
    for tenant in report["loads"]:
        sent = json.loads(path.with_suffix(f".{tenant}.json").read_bytes())
        slow = overlap = 0
        for i, us in enumerate(sent["write_latency_us"]):
            if us > 100_000:
                slow += 1
                scheduled = i*sent["batch"]*1_000_000_000//sent["offered"]
                bins = range(scheduled//10_000_000, (scheduled+us*1000)//10_000_000+1)
                overlap += any(k in busy for k in bins)
        counts[tenant] = dict(over_100ms=slow, overlaps=overlap)
        for i, us in enumerate(sent.get("query_latency_us", ())):
            if us < round(report["query"]["p99_ms"]*1000):
                continue
            # Two panels in the same wave can finish on opposite sides of a
            # stall. Use each panel's own scheduled time and response time.
            at = sent["measured_start_ms"]-start + i//sent["panels"]*sent["query_period_ms"]
            end = at + us/1000
            quota = any(a < end and b > at for a, b in ledger)
            journal = any(a < end and b > at for a, b in journals)
            tail["requests"] += 1
            tail["ledger_overlap"] += quota
            tail["journal_overlap"] += journal
            tail["both"] += quota and journal
    result = dict(bin_ms=10, slow_groups=len(ledger), tenants=counts)
    if tail["requests"]:
        result["hot_at_or_above_p99"] = tail
    return result


def interval(a, b, vm):
    elapsed = (b["unix_ms"]-a["unix_ms"])/1000
    if elapsed <= 0:
        raise ValueError("non-positive observation interval")

    def added(row):
        if vm:
            return min(row["counters"][f"store-{j}"]["vm_rows_added_to_storage_total"] for j in range(3))
        return row["samples_inserted_total"]

    cpu = (service_totals(b, "cpu_seconds") - service_totals(a, "cpu_seconds")) / elapsed
    guest = (b["guest"]["cpu_seconds"] - a["guest"]["cpu_seconds"]) / elapsed
    data = dict(interval_s=round(elapsed, 3), observed_added_per_s=round((added(b)-added(a))/elapsed),
                service_cores=round(cpu, 3), busy_guest_cores=round(guest, 3))
    if "sender_cpu_seconds" in a and b.get("sender_cpu_seconds", 0) >= a["sender_cpu_seconds"]:
        data["sender_cores"] = round((b["sender_cpu_seconds"]-a["sender_cpu_seconds"])/elapsed, 3)
    # The cgroup contains the senders and monitoring process too. Subtract
    # it as a whole so a busy load generator is not counted as outside load.
    groups = [row["guest"].get("cgroup") or {} for row in (a, b)]
    if all("usage_usec" in g.get("cpu.stat", {}) for g in groups):
        first, last = (g["cpu.stat"]["usage_usec"] for g in groups)
        if last >= first:
            group = (last-first)/(1e6*elapsed)
            data.update(cgroup_cores=round(group, 3), outside_cgroup_cores=round(guest-group, 3))
    if all("write_bytes" in p for row in (a, b) for p in row["processes"].values()):
        data["service_write_mib_s"] = round(
            (service_totals(b, "write_bytes")-service_totals(a, "write_bytes"))/(2**20*elapsed), 2)
    if not vm:
        def delta(metric):
            return b[metric]-a[metric]

        count = delta("storage_wal_fdatasync_seconds_count")
        data.update(commits_per_store_s=round(count/(elapsed*3), 2),
                    mean_sync_ms=round(delta("storage_wal_fdatasync_seconds_sum")*1000/count, 2) if count else None,
                    wal_mib_per_store_s=round(delta("storage_wal_bytes_total")/(2**20*elapsed*3), 3))
        if "storage_wal_fdatasync_le_0.1_total" in a:
            data.update(sync_count=int(count),
                        sync_over_100ms=int(count-delta("storage_wal_fdatasync_le_0.1_total")),
                        sync_over_250ms=int(count-delta("storage_wal_fdatasync_le_0.25_total")))
        if "window_cache_hits_total" in a:
            data.update(window_hits=delta("window_cache_hits_total"),
                        window_misses=delta("window_cache_misses_total"))
        if "window_scan_wait_seconds_count" in a:
            queued = delta("window_scan_wait_seconds_count")
            data.update(window_waits=queued, mean_queued_window_ms=round(
                delta("window_scan_wait_seconds_sum") * 1000 / queued, 2) if queued else None)
        for field in ("degraded_read_vectors_total", "pushdown_fallbacks_total", "cold_window_scans_total",
                      "window_input_only_rows_total", "window_folds_total",
                      "window_response_bytes_total", "raw_response_bytes_total",
                      "label_reference_hits_total", "label_reference_misses_total",
                      "label_reference_bytes_saved_total", "rpc_bytes_total"):
            if field in a and field in b:
                data[field.removesuffix("_total")] = delta(field)
    return data


def observed(path):
    r = json.loads(path.read_bytes())
    vm = r.get("write_mode") == "asynchronous"
    out = dict(run=path.stem, system="VictoriaMetrics" if vm else "ZeroMetrics",
               write_mode=r["write_mode"],
               stage=r["stage"], reported_pass=r.get("passed", False), checks=r.get("checks"),
               binary=r.get("binary_sha256"), sender=r.get("sender_sha256"),
               preparation_s=r.get("prefill_s"), offered=r["offered"], workers=r["workers"],
               runtime_workers=r.get("runtime_workers"),
               monitor_errors=len(r.get("monitor_errors", [])), split_history=r.get("split_history", False),
               offline_verified=False)
    if out["reported_pass"]:
        if not __debug__:
            raise RuntimeError("offline verification requires assertions")
        try:
            if vm:
                verified_reference(path)
            else:
                check(path, quiet=True)
        except (AssertionError, OSError, KeyError, ValueError, TypeError, IndexError) as e:
            out["offline_error"] = type(e).__name__ + " " + str(e)[:200]
        else:
            out["offline_verified"] = True
    if r.get("failure"):
        out["failure"] = str(r["failure"])[:320]
    if r.get("persistence"):
        out["persistence"] = r["persistence"]
    if not vm and r.get("tenants"):
        out["sample_rate_limit_per_tenant"] = r["tenants"][0]["quotas"].get("samples_per_second")
    start = r.get("barrier", {}).get("measured_start_ms")
    if not start:
        return out
    trace = r["trace"]
    rows = [row for row in trace if start <= row["unix_ms"] <= start+1000*r["duration"]]
    if rows:
        if vm:
            # VM counts outgoing replica rows, not logical client samples.
            # Preserve native units instead of dividing partial batches by RF.
            ingresses = [sum(row["counters"][f"insert-{i}"]["vm_rpc_rows_pending"]
                             for i in range(2)) for row in rows
                         if all("vm_rpc_rows_pending" in row["counters"].get(f"insert-{i}", {}) for i in range(2))]
            stores = [row["counters"][f"store-{i}"] for row in rows for i in range(3)]
            out["vm_peak"] = dict(
                rpc_pending_replica_rows=max(ingresses, default=None),
                pending_rows_single_store=max((s["vm_pending_rows"] for s in stores if "vm_pending_rows" in s), default=None),
                in_memory_rows_single_store=max((s["storage_rows_inmemory"] for s in stores
                                                 if "storage_rows_inmemory" in s), default=None))
        elif r["write_mode"] == "async":
            if "applied_by_tenant" in trace[-1]:
                out["applied_by_tenant"] = trace[-1]["applied_by_tenant"]
            out["async_peak"] = {field: max(s[field] for s in rows) for field in
                                 ("async_pending_samples", "async_pending_requests", "storage_wal_pending_entries",
                                  "storage_wal_pending_bytes", "async_failed_samples_total", "write_queue_bytes",
                                  "shards_unavailable", "shards_under_replicated")}
            out["async_queue_samples"] = [
                dict(offset_s=(s["unix_ms"] - start) / 1000, pending=s["async_pending_samples"],
                     wal_pending_bytes=s["storage_wal_pending_bytes"])
                for s in (min(rows, key=lambda row: abs(row["unix_ms"]-start-t*1000)) for t in range(0, 301, 60))
            ]
        out.update(peak_rss_mib=round(max(service_totals(row, "rss_bytes") for row in rows)/2**20),
                   min_available_mib=round(min(row["guest"]["available_kib"] for row in rows)/1024))
        groups = [row["guest"]["cgroup"] for row in rows if row["guest"].get("cgroup")]
        if groups:
            for metric in ("memory.current", "memory.swap.current"):
                if all(metric in g for g in groups):
                    out["peak_"+metric+"_mib"] = round(max(g[metric] for g in groups)/2**20)
    if len(rows) > 1:
        first, last = rows[0], rows[-1]
        out["service"] = interval(first, last, vm)
        out["intervals"] = []
        for t in range(60, r["duration"]+1, 60):
            near = min(rows, key=lambda row: abs(row["unix_ms"]-start-t*1000))
            if near["unix_ms"] <= first["unix_ms"]:
                break
            end = (near["unix_ms"]-start)/1000
            out["intervals"].append(dict(end_s=end, **interval(first, near, vm)))
            first = near
    if "confirmed_in_window" not in r:
        return out
    if "on_disk_after_window_s" in r:
        out["through_disk_per_s"] = r["samples"]/(r["duration"]+r["on_disk_after_window_s"])
    out["reached_offered_in_window"] = r["confirmed_in_window"] == r["offered"]*r["duration"]
    out["expected_per_store"] = r.get("expected")
    for key in ("confirmed_in_window", "in_window_per_second", "with_tail_per_second", "trailing_acks", "unsent", "tail_seconds",
                "queries_in_window", "stability", "recovery_seconds", "history_ready_s", "on_disk_after_window_s",
                "replicated_after_window_s", "crash_after_window_s", "completion_poll_ms", "senders_finished_after_window_s",
                "wal_reclaimed_after_window_s"):
        if key in r:
            out[key] = r[key]
    if vm and "recovery_seconds" in r:
        out["history_ready_s"] = r["recovery_seconds"]
    out["per_tenant"] = {t: dict(write_failures=l["write"]["failures"], hot_failures=l["query"]["failures"],
                                  request_p99_ms=l["write_breakdown"]["request_p99_ms"])
                         for t, l in r["loads"].items()}
    for kind in ("write", "query", "cold"):
        out[kind] = r[kind]
    if out["offline_verified"]:
        out["hot_ranges"] = hot_windows(path, r["loads"])
        if timing := write_timing(path, r["loads"]):
            out["write_stages"] = timing
        if not vm and (stalls := quota_stalls(path, r)) is not None:
            out["quota_stalls"] = stalls
    out["cold_in_window"] = sum("error" not in p and p["offset_s"]+p["latency_us"]/1e6 < r["duration"]
                                for p in r["cold_probes"])
    if "after" in r and "before" in r:
        if r["after"] and r["before"]:
            out["object_io"] = {key: sum(r["after"][t][key]-before[key] for t, before in r["before"].items())
                                for key in ("downloadedBytes", "uploadedBytes", "requests", "remoteOnly", "failures")}
            if all("raw" in state for state in r["after"].values()):
                out["remote_raw_parts"] = sum(state["raw"]["remoteOnly"] for state in r["after"].values())
            for name in ("maintenanceRequests", "maintenanceDownloadBytes", "approvedRequests", "approvedBytes"):
                if all(name in r["after"][t] and name in first for t, first in r["before"].items()):
                    out["object_io"][name] = sum(r["after"][t][name]-first[name] for t, first in r["before"].items())
            if r.get("ledgers") and r["ledgers"].keys() >= r["before"].keys():
                out["cold_accounting"] = accounting(r)
    out["recovered"] = r.get("audit", {})
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    print(json.dumps([observed(path) for path in args.reports], indent=2))
