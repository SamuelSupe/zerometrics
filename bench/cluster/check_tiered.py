"""Reconcile both open-loop timelines, tenant meters, cold traffic and recovered replicas."""
import json
import math
from pathlib import Path
import sys

if __package__:
    from .durability import async_drained, flush_interval, reference_drained
    from .stability import stability
else:
    from durability import async_drained, flush_interval, reference_drained
    from stability import stability


def check_latency(summary, samples):
    ordered = sorted(samples)
    assert len(ordered) == summary["attempts"] and ordered[0] > 0
    assert ordered[-1]/1000 == summary["max_ms"] and not summary.get("failures")
    for p in (50, 95, 99):
        assert ordered[math.ceil(len(ordered)*p/100)-1]/1000 == summary[f"p{p}_ms"]


def write_stages(sent):
    """Use paired samples. Subtracting independent latency percentiles is invalid."""
    total = sent["write_latency_us"]
    wake = sent["write_wakeup_latency_us"]
    queue = sent["write_queue_latency_us"]
    assert len(wake) == len(queue) == len(total) > 0
    assert all(0 <= a <= b <= c for a, b, c in zip(wake, queue, total))
    encode = [b-a for a, b in zip(wake, queue)]
    request = [c-b for b, c in zip(queue, total)]
    at = math.ceil(len(total)*99/100)-1
    assert sorted(queue)[at]/1000 == sent["write"]["queue_p99_ms"]
    assert sorted(request)[at]/1000 == sent["write_breakdown"]["request_p99_ms"]
    return dict(wake=wake, encode=encode, request=request)


def check_parallelism(r):
    if "runtime_workers" not in r:
        assert "runtime_settings" not in r and "cpu_ids" not in r
        return
    workers = r["runtime_workers"]
    assert isinstance(workers, int) and 1 <= workers <= r["process_cpus"]
    assert r["cpu_ids"] == sorted(set(r["cpu_ids"])) and len(r["cpu_ids"]) == r["process_cpus"]
    go = dict(GOMAXPROCS=workers)
    servers = [f"{role}-{i}" for role in ("store", "insert", "select") for i in range(r[role+"s"])]
    settings = go
    if r["write_mode"] != "asynchronous":
        settings = dict(go, TOKIO_WORKER_THREADS=workers)
    expected = dict.fromkeys(servers, settings)
    expected.update({f"sender-{t}": go for t in ("101", "202")})
    assert r["runtime_settings"] == expected


def check_loads(path, r):
    """Check the identical open-loop workload independently of the storage system."""
    assert r["passed"] and r["stage"] == "completed" and all(r["checks"].values())
    assert not r["monitor_errors"] and r["trace"]
    assert r["active_series"] == 10_000_000 and r["duration"] == 300
    check_parallelism(r)
    assert 1_000_000 <= r["offered"] <= r["active_series"] and r["offered"] % 4000 == 0
    assert set(r["loads"]) == set(r["audit"]) == {"101", "202"}
    assert len(r["history_ends"]) == 3
    assert r["history_ends"] == [r["history_ends"][0]+i*120 for i in range(3)]
    if r.get("split_history"):
        cuts = r["history_cuts"]
        assert [s["samples"] for s in cuts] == [10_000_000, 20_000_000, 30_000_000]
        assert 0 < cuts[0]["elapsed_s"] < cuts[1]["elapsed_s"] < cuts[2]["elapsed_s"] < r["prefill_s"]
    rate = r["offered"]//2
    seed = math.ceil(4050*rate/5_000_000)
    older = r.get("cold_pools", 1)*1000*3
    expected = 5_000_000 + 25_000*seed + older + rate*310
    assert r["expected"] == 2*expected and r["unsent"] == 0
    assert r["samples"] == 2*rate*300 and r["queries_in_window"] == 1500
    period = r.get("cold_period", 10)
    assert period in (2, 10) and len(r["cold_probes"]) == 2*(300//period)
    start = r["barrier"]["measured_start_ms"]
    if r.get("split_history") and r["write_mode"] in ("async", "asynchronous"):
        drained = async_drained if r["write_mode"] == "async" else reference_drained
        # Independently verify the state before releasing each sender barrier.
        # A later snapshot with the full count cannot prove an earlier flush.
        for cut in r["history_cuts"]:
            assert any(row["t"] <= cut["elapsed_s"]+.001 and drained(row, cut["samples"])
                       for row in r["trace"]), cut
        prefilled = r["expected"] - 2*rate*310
        assert any(row["unix_ms"] < start-10_000 and drained(row, prefilled)
                   for row in r["trace"]), "prefill not on disk before warmup"
    latencies = {"write": [], "query": []}
    timelines = {}
    confirmed = 0
    elapsed = 300
    for t in r["loads"]:
        sent = json.loads(path.with_suffix(f".{t}.json").read_bytes())
        timelines[t] = sent.copy()
        assert sent["offered"] == rate and sent["series"] == 5_000_000
        if "cold_period" in r:
            assert sent["archive_seed"] == dict(tenant=int(t), pools=r["cold_pools"], ends=r["history_ends"])
        assert sent.get("history_sweeps", 0) == (3 if r.get("split_history") else 0)
        if "panel_seed_rate" in sent:
            assert r["split_history"] and sent["panel_seed_rate"] == 2_000_000
        assert sent["fixed_window"] and sent["dense"] and sent["varied"] and sent["prepared"]
        assert sent["start_ms"] % 30000 == 0
        assert abs(sent["measured_start_ms"]-start) <= 1 and not sent["stopped"]
        assert sent["batch"] == 2000 and sent["warm"] == 10 and sent["duration"] == 300
        assert sent["panels"] == 25 and sent["panel_seed"] == seed and sent["query_period_ms"] == 10000
        assert sent["issued_including_warm"] == sent["ack_including_warm"] == rate*310
        assert sent["samples"] == rate*300 and not sent["unsent"] and sent["queries_in_window"] == 750
        assert 0 <= sent["confirmed_in_window"] <= sent["samples"]
        assert sent["batch"] == r.get("batch", 2000) == 2000 and sent["workers"]*2 == r["workers"]
        # Deadlines have nanosecond precision but durations are truncated to
        # microseconds. Bound the count on both sides of the last microsecond.
        per_second = rate//sent["batch"]
        end = 300*10**9
        completions = [j*10**9//per_second+us*1000 for j, us in enumerate(sent["write_latency_us"])]
        low = sum(ns+999 < end for ns in completions)
        high = sum(ns < end for ns in completions)
        assert low*2000 <= sent["confirmed_in_window"] <= high*2000
        assert all((j//25)*10**7+v < 300*10**6 for j, v in enumerate(sent["query_latency_us"]))
        assert max(completions) <= sent["elapsed"]*10**9 + 1
        elapsed = max(elapsed, sent["elapsed"])
        confirmed += sent["confirmed_in_window"]
        if "write_wakeup_latency_us" in sent:
            write_stages(sent)
            sent.pop("write_wakeup_latency_us")
            sent.pop("write_queue_latency_us")
        for kind, count in (("write", rate*300//2000), ("query", 750)):
            timeline = sent.pop(kind+"_latency_us")
            assert len(timeline) == count
            check_latency(sent[kind], timeline)
            latencies[kind].extend(timeline)
        assert sent == r["loads"][t]
        probes = [p for p in r["cold_probes"] if p["tenant"] == t]
        assert {p["window_end"] for p in probes} == set(r["history_ends"])
        assert sorted(p["offset_s"] for p in probes) == list(range(period//2, 300, period))
        if "cold_pools" in r:
            for wave, probe in enumerate(sorted(probes, key=lambda p: p["offset_s"])):
                assert probe["pool"] == wave*r["cold_pools"]//(300//period)
        for p in probes:
            assert "error" not in p and p["offset_s"]+p["latency_us"]/1e6 < 300
            assert p["window_end"]+7200 <= start/1000+p["offset_s"]
            if "history_offsets_s" in r:
                assert r["history_offsets_s"] == [0, 130, 250]
                j = sum(p["offset_s"] >= t for t in r["history_offsets_s"]) - 1
                assert p["window_end"] == r["history_ends"][j]
        a = r["audit"][t]
        assert a["older_samples_checked"] == older and a["series_checked"] == 5_000_000
        assert a["samples_checked"]+older == expected
    assert len({"write_wakeup_latency_us" in t for t in timelines.values()}) == 1
    for key, times in latencies.items():
        check_latency(r[key], times)
    check_latency(r["cold"], [p["latency_us"] for p in r["cold_probes"]])
    assert confirmed == r["confirmed_in_window"] and math.isclose(confirmed/300, r["in_window_per_second"])
    if "target_in_window" in r:
        assert (confirmed >= 300_000_000) == r["target_in_window"]
    if "trailing_acks" in r:
        assert r["trailing_acks"] == r["samples"] - confirmed
    assert math.isclose(max(elapsed-300, 0), r["tail_seconds"])
    assert math.isclose(r["samples"]/elapsed, r["with_tail_per_second"])
    if "completion_poll_ms" in r:
        assert r["completion_poll_ms"] == 50 and r["senders_finished_after_window_s"] >= 0
        if "replicated_after_window_s" in r:
            assert r["senders_finished_after_window_s"] <= r["replicated_after_window_s"]
    if r["offered"] > 1_000_000:
        assert min(r["in_window_per_second"], r["with_tail_per_second"]) >= 1_000_000
    stats = stability(timelines)
    if "stability" in r:
        assert stats == r["stability"], (stats, r["stability"])
    return stats


def check(path, *, quiet=False):
    r = json.loads(path.read_bytes())
    stats = check_loads(path, r)
    assert r["copies"] == r["stores"] == 3 and r["indexed_log"]
    if "history_ready_s" in r:
        assert r["split_history"] and 0 < r["history_ready_s"] <= r["recovery_seconds"]
    if r["write_mode"] == "async":
        assert r["wal"] == "async" and flush_interval(r) == 1
        policy = r["persistence"]
        assert policy["acknowledgement"] == "buffered" and policy["wal"] == "async"
        assert policy["sync_copies_at_ack"] == 0 and policy["required_copies"] == 3
        assert policy["flush_interval_ms"] == 1000 and policy["flush_bytes"] == 64 << 20
        assert r["checks"]["async_drain"]
        assert 0 <= r["replicated_after_window_s"] <= r["on_disk_after_window_s"]
        assert r["crash_after_window_s"] >= r["on_disk_after_window_s"] + 2
        warm_and_measured = sum(v["ack_including_warm"] for v in r["loads"].values())
        prefill = r["expected"] - warm_and_measured
        assert r["drained_prefill"] < r["barrier"]["measured_start_ms"] - 10000
        assert any(row["unix_ms"] == r["drained_prefill"] and async_drained(row, prefill)
                   for row in r["trace"])
        assert any(row["unix_ms"] == r["drained_wal"] and async_drained(row, r["expected"])
                   for row in r["trace"])
        assert async_drained(r["trace"][-1], r["expected"])
        assert async_drained(r["recovered_flush"], r["expected"] + 2)
        for row in r["trace"]:
            assert not row["async_failed_samples_total"] and not row["async_failed_requests_total"]
    else:
        assert r["write_mode"] == "all" and r["wal"] == "sync"
    assert (r["shards"], r["inserts"], r["selects"]) == (8, 2, 2)
    assert {t["id"] for t in r["tenants"]} == set(r["loads"]) == {"101", "202"}
    expected = r["expected"]//2
    rate = r.get("sample_rate_limit_per_tenant", 10_000_000)
    assert rate in (None, 10_000_000)
    if rate is None:
        assert r["write_mode"] == "async"
    if "sample_rate_limit_per_tenant" in r and r["write_mode"] == "async":
        # The application counters must agree per tenant even when an
        # independent rate ledger is enabled, including both restart probes.
        assert r["trace"][-1]["applied_by_tenant"] == {t: expected for t in r["loads"]}
        assert r["recovered_flush"]["applied_by_tenant"] == {t: expected+1 for t in r["loads"]}
    for tenant in r["tenants"]:
        t = tenant["id"]
        assert tenant["storage_binding"] == "cold"
        assert tenant["quotas"].get("samples_per_second") == rate
        assert tenant["quotas"]["registered_series"] == 6_000_000
        assert tenant["quotas"]["cold_read_requests"] == 4096 and tenant["quotas"]["concurrent_queries"] == 64
        assert tenant["policy"]["tiers"][0]["storage"]["type"] == "object"
        if "cold_period" in r:
            assert r["audit"][t]["archived_values_checked"] == r["cold_pools"]*3000
            restored = r["recovered_ledgers"][t]
            assert restored["chargedSamplesTotal"] == (expected+1 if rate else 0) and not restored["rejected"]
        usage = r["ledgers"][t]
        assert usage["chargedSamplesTotal"] == (expected if rate else 0) and not usage["rejected"]
        assert usage["chargedColdBytesTotal"] > 0 and usage["chargedRequestsTotal"] > 0
        assert usage["reservedBytes"] == usage["concurrentQueries"] == 0
        first, last = r["before"][t], r["after"][t]
        assert first["localBytes"] == last["localBytes"] == 0 and not last["pendingUpload"]
        copies_per_window = r["copies"] * r["shards"]
        assert first["remoteOnly"] == copies_per_window and last["remoteOnly"] == 3*copies_per_window
        for billed, metric in (("chargedColdBytesTotal", "downloadedBytes"), ("chargedRequestsTotal", "requests")):
            delta = last[metric] - first[metric]
            assert usage[billed] == delta, (t, billed, usage[billed], metric, delta)
        if "approvedRequests" in last:
            assert last["approvedRequests"] - first["approvedRequests"] == usage["chargedRequestsTotal"]
            assert last["approvedBytes"] - first["approvedBytes"] == usage["chargedColdBytesTotal"]
        assert first["min_remote_only"] == 1 and last["min_remote_only"] >= 3
        if r.get("split_history"):
            assert tenant["policy"]["raw_storage"]["type"] == "object"
            assert first["min_raw_remote_only"] >= 1 and last["min_raw_remote_only"] >= 3
            assert first["raw"]["remoteOnly"] >= copies_per_window
            assert last["raw"]["remoteOnly"] >= 3*copies_per_window
            assert last["raw"]["remoteBytes"] > first["raw"]["remoteBytes"] > 0
        assert last["through"] >= r["history_ends"][-1]*1000
        assert all(last[k] > first[k] for k in ("remoteOnly", "uploadedBytes", "downloadedBytes", "requests"))
        assert last["failures"] == first["failures"]
    if "recovered_rollups" in r:
        expected_groups = {(tenant, pool, j, stat) for tenant in r["loads"]
                           for pool in {0, r["cold_pools"]-1} for j in range(3)
                           for stat in ("count", "increase")}
        for group in r["recovered_rollups"]:
            j, stat = group["window"], group["stat"]
            expected_groups.remove((group["tenant"], group["pool"], j, stat))
            total = 100 if stat == "count" else (0 if j == 0 else 100_000)
            assert group["rows"] == {f"svc-{i}": [r["history_ends"][j], total] for i in range(10)}
        assert not expected_groups
    end = r["trace"][-1]
    assert end["samples_inserted_total"] == r["expected"]
    if "storage_wal_retiring_slots" in end:
        assert end["storage_wal_retiring_slots"] == 0
        assert math.isfinite(r["wal_reclaimed_after_window_s"]) and r["wal_reclaimed_after_window_s"] >= 0
    if "storage_wal_fdatasync_seconds_count" in end:
        assert end["storage_wal_entries_total"] > 0 and end["storage_wal_bytes_total"] > 0
        assert end["storage_wal_append_seconds_total"] > 0 and end["storage_wal_fdatasync_seconds_sum"] > 0
        prefix = "storage_wal_fdatasync_le_"
        for row in r["trace"]:
            buckets = sorted((float(k[len(prefix):-6]), v) for k, v in row.items() if k.startswith(prefix))
            assert math.isinf(buckets[-1][0]) and buckets[-1][1] == row["storage_wal_fdatasync_seconds_count"]
            assert all(a[1] <= b[1] for a, b in zip(buckets, buckets[1:]))
    assert not any(end[f] for f in ("write_queue_bytes", "rejected_total", "duplicates_total",
                                    "incomplete_queries_total", "query_errors_total"))
    for extra, key in ((0, "drain"), (2, "recovered_drain")):
        assert len(r[key]) >= 2
        for row in r[key][-2:]:
            assert row["points_per_store"] == [r["expected"]+extra]*3
            assert row["series_per_store"] == [r["active_series"]+extra]*3
            assert not row["mismatched_slots"]
    if quiet:
        return r
    confirmed = r["confirmed_in_window"]
    print(f"{path} verified, {confirmed/300:.1f} ACK/s in window, "
          f"{r['with_tail_per_second']:.1f} ACK/s including tail, {r['expected']} recovered samples")
    print(f"P99 ms for writes {r['write']['p99_ms']:.3f}, hot queries {r['query']['p99_ms']:.3f}, "
          f"cold queries {r['cold']['p99_ms']:.3f}")
    print(f"Longest ACK gap {stats['max_ack_gap_ms']:.3f} ms, minimum rolling ACK/s "
          f"{stats['min_rolling_1s_per_second']:.0f} (1 s), {stats['min_rolling_10s_per_second']:.0f} (10 s)")
    return r


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) < 2:
        raise SystemExit("run python3 check_tiered.py REPORT.json [...] with assertions enabled")
    for arg in sys.argv[1:]:
        check(Path(arg))
