"""Bounded, cluster-only mixed load with a complete post-crash sample audit."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "tests/cluster"), str(ROOT / "bench")]
from cluster import Cluster, eventually, http, query, series, write
from verify import audit, bounds, expected_value
from access import cluster as sender_env
import tenancy


def digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def counters(c, names):
    result = {}
    for name in names:
        # The gateway exposes lane counters for the authenticated tenant.
        # Its network, commit and placement counters cover the whole process.
        tenants = c.cfg["tenants"]
        for index, tenant in enumerate(tenants if name not in c.nodes else tenants[:1]):
            status, _, body = http(c.urls[name] + "/metrics",
                                   headers=tenancy.headers(tenant["id"]), auth=False)
            assert status == 200, (name, status)
            for line in body.decode().splitlines():
                if not index and line.startswith("zerometrics_storage_wal_fdatasync_seconds_bucket{"):
                    key, value = line.split()
                    bound = key.split('"')[1]
                    key = f"storage_wal_fdatasync_le_{bound}_total"
                    result[key] = result.get(key, 0) + int(value)
                    continue
                if not line.startswith("zerometrics_") or "{" in line:
                    continue
                key, value = line.split()
                key = key.removeprefix("zerometrics_")
                if key == "samples_inserted_total" and name in c.inserts:
                    lane = f"applied/{tenant['id']}"
                    result[lane] = result.get(lane, 0) + int(value)
                if not index and key == "rpc_failures_total":
                    result[name + "_rpc_failures"] = int(float(value))
                if not index and (key.startswith("async_") or key.startswith("storage_wal_")):
                    if key.endswith(("_entries", "_entries_total", "_bytes", "_since_ms",
                                     "_samples", "_samples_total", "_requests", "_requests_total")):
                        result[f"{name}/{key}"] = int(value)
                if not index or key in {"samples_inserted_total", "duplicates_total", "rejected_total",
                                        "late_total", "queries_total", "query_errors_total", "batch_queries_total",
                                        "batch_fallbacks_total", "write_queue_bytes"}:
                    result[key] = result.get(key, 0) + float(value)
    return result


def snapshot(c, since):
    metrics = counters(c, list(c.processes))
    row = {"t": round(time.monotonic() - since, 3)}
    for field in ("write_queue_bytes", "shards_under_replicated",
                  "rpc_bytes_total", "rebalance_bytes_total", "shards_unavailable",
                  "samples_inserted_total", "incomplete_queries_total", "wal_resident_bytes",
                  "snapshot_open_retries_total", "head_estimate_bytes", "rpc_failures_total",
                  "query_errors_total", "duplicates_total", "rejected_total", "queries_total"):
        row[field] = int(metrics[field])
    for field in ("retired_scans_total", "rpc_calls_total", "zerolang_enabled",
                  "async_accepted_samples_total", "async_applied_samples_total", "async_failed_samples_total",
                  "async_pending_samples", "async_pending_requests", "async_accepted_requests_total",
                  "async_failed_requests_total", "storage_wal_buffered_entries_total",
                  "storage_wal_flushed_entries_total", "storage_wal_pending_entries", "storage_wal_pending_bytes",
                  "query_fanout_total", "degraded_read_vectors_total", "pushdown_queries_total", "pushdown_fallbacks_total",
                  "window_cache_hits_total", "window_cache_misses_total", "window_cache_bytes",
                  "cold_window_scans_total", "window_input_only_rows_total", "window_folds_total",
                  "label_reference_hits_total", "label_reference_misses_total", "label_reference_bytes_saved_total",
                  "raw_response_bytes_total", "window_response_bytes_total",
                  "storage_wal_entries_total", "storage_wal_bytes_total", "storage_wal_retiring_slots",
                  "storage_wal_append_seconds_total", "storage_wal_fdatasync_seconds_count",
                  "storage_wal_fdatasync_seconds_sum",
                  "checkpoint_wait_seconds_sum", "checkpoint_wait_seconds_count",
                  "window_scan_wait_seconds_sum", "window_scan_wait_seconds_count",
                  "commit_seconds_sum", "commit_seconds_count"):
        if field in metrics:
            row[field] = metrics[field]
    # Keep histogram buckets flat, like the counters carried across node retirement.
    row.update((k, v) for k, v in metrics.items() if k.startswith("storage_wal_fdatasync_le_"))
    if c.cfg["write_mode"] == "async":
        row["applied_by_tenant"] = {str(t["id"]): metrics[f"applied/{t['id']}"] for t in c.cfg["tenants"]}
        row["async_progress"] = {
            node: {k.split("/", 1)[1]: v for k, v in metrics.items() if k.startswith(node+"/")}
            for node in c.inserts + c.stores
        }
    row["processes"] = {}
    for name, proc in c.processes.items():
        root = Path(f"/proc/{proc.pid}")
        values = (root/"stat").read_text().split(") ", 1)[1].split()
        swap_kib = next((int(s.split()[1]) for s in (root/"status").read_text().splitlines()
                         if s.startswith("VmSwap:")), 0)
        row["processes"][name] = {
            "major_faults": int(values[9]),
            "swap_bytes": swap_kib * 1024,
            "cpu_seconds": (int(values[11]) + int(values[12])) / os.sysconf("SC_CLK_TCK"),
            "rss_bytes": int(values[21]) * os.sysconf("SC_PAGE_SIZE"),
            "rpc_failures": metrics.get(name + "_rpc_failures"),
        }
    return row


def placement(c):
    r = json.loads(c.admin("status").stdout)["route"]
    assert r["pending"] is None
    return [(v["start"], v["end"], sorted(v["owners"])) for v in r["ring"]["ranges"]]


def wait_caught_up(c, expected, progress, expected_series=None, timeout=20):
    """Audit all three physical copies outside any handoff. WAL offsets are local."""
    started = time.monotonic()
    expected_slots = set(range(c.cfg["virtual_slots"]))
    stable = 0
    while True:
        stores = []
        for name in c.stores:
            data = c.status(name)
            cells = {int(s): v for s,v in data["slots"].items()}
            assert not data["clock_skewed"] and set(cells) == expected_slots
            stores.append(cells)
        waiting = []
        for slot in sorted(expected_slots):
            peers = [cells[slot] for cells in stores]
            if any(p["damaged"] for p in peers) or len({(p["series"],p["points"]) for p in peers}) != 1:
                waiting.append(slot)
        totals = [sum(g["points"] for g in groups.values()) for groups in stores]
        series = [sum(g["series"] for g in groups.values()) for groups in stores]
        match = (not waiting and all(n == expected for n in totals)
                 and (expected_series is None or all(n == expected_series for n in series)))
        stable = stable + 1 if match else 0
        elapsed = time.monotonic() - started
        progress.append(dict(t=round(elapsed, 4), mismatched_slots=waiting, points_per_store=totals,
                             series_per_store=series))
        if stable >= 2:
            return
        if elapsed > timeout:
            raise AssertionError(("replicas did not catch up", progress[-1]))
        time.sleep(.12)


def verify_points(url, report):
    def check(pool):
        at, _, count = bounds(report, pool * 1000)
        expr = 'zm_http_requests_total{pool="' + str(pool) + '"}[1h]'
        rows = query(url, expr, at / 1000 + 1)
        seen = set()
        for row in rows:
            labels = row["metric"]
            i = int(labels["instance"].removeprefix("host-"))
            assert i not in seen and 0 <= i < 1000, (pool, i)
            seen.add(i)
            assert labels == {"__name__": "zm_http_requests_total", "job": "api", "cluster": "production",
                              "service": f"svc-{i%10}", "zone": f"zone-{i//10%4}",
                              "instance": f"host-{i}", "pool": str(pool)}, labels
            assert len(row["values"]) == count, (pool, i, len(row["values"]), count)
            for j, (ts, val) in enumerate(row["values"]):
                timestamp = report["start_ms"] + j * report["series"] * 1000 // report["offered"]
                expected = expected_value(report, pool * 1000 + i, j + 1)
                assert round(ts * 1000) == timestamp and float(val) == expected, (pool, i, j, ts, val)
        assert len(seen) == 1000, (pool, len(seen))
        return len(seen) * count

    with ThreadPoolExecutor(max_workers=3) as jobs:
        return sum(jobs.map(check, range(report["series"] // 1000)))


def network_check(c, load):
    normal, raw = [c.urls[n] for n in c.selects]
    at = bounds(load, 0)[0] / 1000 + 1
    expr = "sum by (service) (count_over_time(zm_http_requests_total[10m]))"
    before = counters(c, c.stores)
    pushed = query(normal, expr, at)
    during = counters(c, c.stores)
    generic = query(raw, expr, at)
    after = counters(c, c.stores)
    view = lambda data: sorted((v["metric"]["service"], v["value"]) for v in data)
    assert len(pushed) == 10 and view(pushed) == view(generic), (pushed, generic)
    assert sum(float(v["value"][1]) for v in pushed) == load["ack_including_warm"]
    window_bytes = during["window_response_bytes_total"] - before["window_response_bytes_total"]
    raw_bytes = after["raw_response_bytes_total"] - during["raw_response_bytes_total"]
    assert window_bytes and raw_bytes and before["raw_response_bytes_total"] == during["raw_response_bytes_total"]
    return dict(expression=expr, compressed_window_bytes=int(window_bytes), compressed_raw_bytes=int(raw_bytes))


def run(c, args, report):
    c.launch()
    c.stop(c.selects[1])
    c.start(c.selects[1], "--no-pushdown")
    c.wait()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    # A fixed origin before the first panel end keeps the initial rates defined.
    start = (int(time.time()) - 65) * 1000
    cmd = [args.sender, "-url", w, "-query-url", q, "-series", args.series,
           "-rate", args.rate, "-seconds", args.seconds, "-batch", 1000,
           "-workers", 8, "-warm", 2, "-panels", 2, "-query-period", "1s", "-base-ms", start]
    report["args"] = list(map(str, cmd[5:]))
    before = time.monotonic()
    trace = report["trace"] = [snapshot(c, before)]
    with subprocess.Popen(list(map(str, cmd)), stdout=subprocess.PIPE, text=True, env=sender_env(c)) as proc:
        while proc.poll() is None:
            try:
                proc.wait(timeout=.5)
            except subprocess.TimeoutExpired:
                trace.append(snapshot(c, before))
        assert proc.returncode == 0
        load = report["load"] = json.load(proc.stdout)
    trace.append(snapshot(c, before))
    print("confirmed samples and write/query p99 (ms)", load["samples"], load["write"]["p99_ms"],
          load["query"]["p99_ms"], flush=True)
    assert not load["stopped"] and not load["write"]["failures"] and not load["query"]["failures"], load
    assert load["samples"] == args.seconds * args.rate and load["query"]["attempts"] == args.seconds * 2
    assert load["ack_including_warm"] == load["issued_including_warm"] == (args.seconds + 2) * args.rate
    assert trace[-1]["samples_inserted_total"] == load["ack_including_warm"]
    assert trace[-1]["write_queue_bytes"] == 0
    wait_caught_up(c, load["ack_including_warm"], report.setdefault("drain", []))
    trace.append(snapshot(c, before))
    assert all(trace[-1][k] == 0 for k in ("write_queue_bytes", "shards_under_replicated", "shards_unavailable", "incomplete_queries_total"))
    report["network"] = network_check(c, load)
    report["online"] = audit(q, load, 2, "all")
    assert report["online"]["series_matching"] == args.series
    report["online_verified_points"] = verify_points(q, load)
    assert report["online_verified_points"] == load["ack_including_warm"]
    print("all labels, timestamps and values matched before crash", report["online_verified_points"], flush=True)
    t = time.monotonic()
    for n in c.stores:
        c.processes[n].send_signal(signal.SIGKILL)
    for n in c.stores:
        assert c.processes.pop(n).wait(timeout=10) == -signal.SIGKILL
        c.start(n)
    c.wait()
    old = bounds(load, 0)
    eventually(lambda: float(query(q, 'zm_http_requests_total{pool="0",instance="host-0"}',
                                    old[0]/1000 + 1)[0]["value"][1]) == old[1], timeout=60)
    report["old_read_seconds"] = time.monotonic() - t
    point = int(time.time()) * 1000
    probe = series({"__name__": "restart_probe"}, [(point, 42)])
    assert write(c.urls[c.inserts[1]], probe)[0] == 204
    assert query(c.urls[c.selects[1]], "restart_probe", point/1000+1)[0]["value"][1] == "42"
    report["recovery_seconds"] = time.monotonic() - t
    wait_caught_up(c, load["ack_including_warm"] + 1, report.setdefault("recovered_drain", []))
    report["restored"] = audit(q, load, 2, "all")
    assert report["restored"]["series_matching"] == args.series
    report["restored_verified_points"] = verify_points(c.urls[c.selects[1]], load)
    assert report["restored_verified_points"] == load["ack_including_warm"]
    print("recovered, read and wrote in", round(report["recovery_seconds"], 3), "seconds",
          "verified", report["restored_verified_points"], "points", report["network"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--sender", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--shards", type=int, default=64)
    parser.add_argument("--series", type=int, default=20000)
    parser.add_argument("--rate", type=int, default=40000)
    parser.add_argument("--seconds", type=int, default=15)
    args = parser.parse_args()
    if not (1 <= args.seconds <= 300 and args.series >= 2000 and args.rate >= args.series
            and not args.rate % 1000 and not args.series % 1000 and args.rate <= args.series * 1000):
        parser.error("Use 1..300 seconds and whole pools of 1000. The rate must cover every series.")
    args.report.parent.mkdir(exist_ok=True, parents=True)
    report = dict(passed=False, binary_sha256=digest(args.binary), sender_sha256=digest(args.sender),
                  host=platform.platform(), scope="one Linux guest, loopback", cpus=os.cpu_count(),
                  shards=args.shards, copies=3, write_mode="all", stores=3, inserts=2, selects=2)
    try:
        with tempfile.TemporaryDirectory(prefix="zm-load-") as root:
            with Cluster(args.binary, root, shards=args.shards, mode="all", resources={"request_timeout_ms": 12000}) as c:
                report["resources"] = c.cfg["resources"]
                run(c, args, report)
                report["passed"] = True
    finally:
        args.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
