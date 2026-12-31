"""Five-minute RF=3, ten-million-series mixed test. Run inside OrbStack Linux."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode

from run import placement, Cluster, counters, digest, eventually, query, series, snapshot, wait_caught_up, write
from cluster import http
from access import cluster as sender_env
from device import device_for, mount, stats


SERIES, RATE, SECONDS, WARM, PANELS = 10_000_000, 1_000_000, 300, 10, 50


def save(path, report, stage):
    report["stage"] = stage
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps(report, indent=2) + "\n")
    tmp.replace(path)
    print(stage, flush=True)


def rebalance(c, moves):
    """Add three independent volumes, then drain them with coverage checks."""
    for op, prefix in (("add","expand"),("drain","shrink")):
        for i, node in enumerate(c.nodes[3:]):
            name = f"{prefix}-{i}"
            event = dict(operation=op, node=node, task=name, started_ms=time.time_ns() // 1_000_000)
            moves.append(event)
            storage = c.cfg["storage"]
            c.cfg["previous"] = {n["id"]: n.get("weight", 100) for n in storage if not n["standby"]}
            storage[c.nodes.index(node)]["standby"] = op == "drain"
            c.publish(c.candidate(name+"-dual"), timeout=110, flags=("--require-all",))
            del c.cfg["previous"]
            receipt = c.publish(c.candidate(name+"-cut"), timeout=110, flags=("--require-all", "--jobs", "4"))
            event["coverage_digest"] = json.loads(receipt.stdout)["coverage_digest"]
            assert event["coverage_digest"]
            event["finished_ms"] = time.time_ns() // 1_000_000
            print(name, "ms", event["finished_ms"] - event["started_ms"], flush=True)


def migration_times(load, moves):
    # Use planned initiation times, so a delayed request remains assigned to
    # its original phase. Preserve the full timeline in the sender artifact.
    def summary(rows):
        values = sorted(v for v in rows if v > 0)
        if not values:
            return dict(count=0)
        return dict(count=len(values), p99_ms=values[math.ceil(len(values)*.99)-1]/1000,
                    max_ms=values[-1]/1000)

    rate = load["offered"] // load["batch"]
    writes = load.pop("write_latency_us")
    queries = load.pop("query_latency_us")
    assert len(writes) == rate * SECONDS and len(queries) == PANELS * (SECONDS//10)

    def interval(first, last):
        start = first["started_ms"] - load["measured_start_ms"]
        end = last["finished_ms"] - load["measured_start_ms"]
        lo, hi = (math.ceil(t * rate / 1000) for t in (start, end))
        qlo, qhi = (math.ceil(t / 10_000) * PANELS for t in (start, end))
        return dict(write=summary(writes[lo:hi]), query=summary(queries[qlo:qhi]))

    phases = dict(expansion=interval(moves[0], moves[2]), shrink=interval(moves[3], moves[5]))
    phases.update((m["task"], interval(m, m)) for m in moves)
    return interval(moves[0], moves[-1]), phases


def probe_moves(c, stopped):
    """Cover short cutovers between dashboard waves, including the shutdown of retired stores."""
    start, wall = time.monotonic(), time.time_ns() // 1_000_000
    at = wall // 1000 - 30
    expr = 'count by (service) (zm_http_requests_total{pool="0"})'
    suffix = "/api/v1/query?" + urlencode(dict(query=expr, time=at, timeout="2s"))
    expected = {f"svc-{i}": [at, "100"] for i in range(10)}

    def check(i, due):
        name = c.selects[i % len(c.selects)]
        row = dict(scheduled_ms=wall + i * 50, node=name, status=None)
        try:
            status, _, body = http(c.urls[name] + suffix, timeout=3)
            row["status"] = status
            result = json.loads(body)
            assert status == 200 and result["status"] == "success", body[:256]
            rows = result["data"]["result"]
            assert len(rows) == 10 and all(set(v["metric"]) == {"service"} for v in rows)
            assert {v["metric"]["service"]: v["value"] for v in rows} == expected, rows
        except Exception as e:
            row["error"] = repr(e)[:384]
        row["ms"] = round((time.monotonic() - due) * 1000, 3)
        return row

    futures = []
    with ThreadPoolExecutor(8) as probes:
        while not stopped.is_set():
            i = len(futures)
            due = start + i * .05
            if stopped.wait(max(0, due - time.monotonic())):
                break
            futures.append(probes.submit(check, i, due))
    rows = [f.result() for f in futures]
    latency = sorted(r["ms"] for r in rows)
    assert latency, "empty migration probe"
    return dict(expression=expr, at=at, count=len(rows), interval_ms=50,
                errors=sum("error" in r for r in rows), http_503=sum(r["status"] == 503 for r in rows),
                p99_ms=latency[math.ceil(len(rows)*.99)-1], max_ms=latency[-1], timeline=rows)


def load_test(c, args, report):
    active = report["active_series"]
    rate = report["offered"]
    endpoints = lambda names: ",".join(c.urls[n] for n in names)
    cmd = [str(args.sender), "-url", endpoints(c.inserts), "-query-url", endpoints(c.selects),
           "-series", str(active), "-rate", str(rate), "-seconds", str(SECONDS),
           "-batch", "2000", "-workers", str(args.workers), "-warm", str(WARM),
           "-panels", str(PANELS), "-query-period", "10s", "-prepare", "-dense", "-varied",
           "-fixed-window", "-timeline"]
    report["command"] = cmd
    c.launch()
    original = placement(c)
    if args.move:
        report["move_after_s"] = args.move_after
        # Registration and dashboard history are outside timed traffic.
        move_at = active + PANELS * 1000 * 405 + rate * (WARM + args.move_after)
    before = time.monotonic()
    retired = {}
    trace = report["trace"] = []
    device = device_for(c.root)
    report["filesystem"] = mount(c.root).split()[1]
    report["device_counters_available"] = device is not None

    def record(sender=None):
        row = snapshot(c, before)
        for key, value in retired.items():
            row[key] += value
        row["unix_ms"] = time.time_ns() // 1_000_000
        row["free_disk"] = shutil.disk_usage(c.root).free
        row["device"] = stats(device)
        if sender is not None:
            try:
                usage = Path(f"/proc/{sender.pid}/statm").read_text().split()
                if len(usage) > 1:
                    row["sender_rss_bytes"] = int(usage[1]) * os.sysconf("SC_PAGE_SIZE")
            except (FileNotFoundError, ProcessLookupError):
                pass
        if args.move and report.get("moves") and "finished_ms" not in report["moves"][-1]:
            step = report["moves"][-1]
            view = c.status()
            route = view["route"]
            row["move"] = dict(task=step["task"], version=route["ring"]["version"],
                               pending=route["pending"] is not None,
                               unavailable=view["unavailable"], under_replicated=view["under_replicated"])
        trace.append(row)
        if row["free_disk"] < 8 << 30:
            raise RuntimeError("less than 8 GiB free on the test volume")

    record()
    save(args.report, report, "registration, prefill and timed traffic")
    load_path = args.report.with_suffix(".sender.json")
    movement = None
    probes, stopped = None, threading.Event()
    with (ThreadPoolExecutor(max_workers=2) as admin, load_path.open("w") as out,
          subprocess.Popen(cmd, stdout=out, env=sender_env(c)) as proc):
        try:
            while proc.poll() is None:
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    record(proc)
                    if args.move and movement is None and trace[-1]["samples_inserted_total"] >= move_at:
                        if args.move_probes:
                            probes = admin.submit(probe_moves, c, stopped)
                        movement = admin.submit(rebalance, c, report.setdefault("moves", []))
                    if movement is not None and movement.done() and not retired and not movement.exception():
                        # Continue serving real traffic with only the three
                        # original processes as soon as the move commits.
                        extra = c.nodes[3:]
                        for key, value in counters(c, extra).items():
                            if key in trace[-1] and key.endswith(("_total", "_sum", "_count")):
                                retired[key] = type(trace[-1][key])(value)
                        # A drained standby still votes in publications. Retire
                        # all three identities before taking the hosts away.
                        eventually(lambda: all(not c.status(n)["slots"] for n in extra), timeout=90)
                        c.cfg["storage"] = c.cfg["storage"][:3]
                        c.publish(c.candidate("retire"), timeout=110, flags=("--require-all",))
                        for name in extra:
                            assert c.processes[name].wait(timeout=10) == 0
                            c.stop(name)
                        del c.nodes[3:]
                        report["stores_removed_ms"] = time.time_ns() // 1_000_000
                    if probes is not None and retired and trace[-1]["unix_ms"] >= report["stores_removed_ms"] + 1000:
                        stopped.set()
                    if len(trace) % 10 == 0:
                        save(args.report, report, "load in progress")
            assert proc.returncode == 0, proc.returncode
        finally:
            stopped.set()
            if proc.poll() is None:
                proc.terminate()
    if probes is not None:
        report["move_probes"] = probes.result()
    record()
    load = report["load"] = json.loads(load_path.read_text())
    report["in_window_per_second"] = load["confirmed_in_window"] / SECONDS
    report["trailing_acks"] = load["samples"] - load["confirmed_in_window"]
    report["tail_seconds"] = max(0, load["elapsed"] - SECONDS)
    print("samples", load["samples"], "in window", load["confirmed_in_window"],
          "write", load["write"], "query", load["query"], flush=True)
    save(args.report, report, "checking applied points on all replicas")
    assert not load["stopped"] and not load["write"]["failures"], load
    assert load["ack_including_warm"] == load["issued_including_warm"]
    assert load["fixed_window"] and load["duration"] == SECONDS and load["offered"] == rate
    assert load["warm"] == WARM and load["dense"] and load["varied"] and load["batch"] == 2000
    assert load["ack_including_warm"] == load["samples"] + WARM * rate
    assert 0 <= load["confirmed_in_window"] <= load["samples"] == SECONDS * rate - load["unsent"]
    assert load["panel_seed"] == 405 and load["series"] == active
    if args.move:
        assert movement is not None
        movement.result()
        first = report["moves"][0]["started_ms"] - load["measured_start_ms"]
        last = report["moves"][-1]["finished_ms"] - load["measured_start_ms"]
        assert len(report["moves"]) == 6 and 0 <= first < last <= SECONDS * 1000
        report["move_interval_ms"] = [first, last]
        report["during_moves"], report["move_phases"] = migration_times(load, report["moves"])
        print("during moves", report["during_moves"], flush=True)
        removed = report["stores_removed_ms"] - load["measured_start_ms"]
        assert last <= removed < SECONDS * 1000
        eventually(c.complete)
    else:
        load.pop("write_latency_us")
        load.pop("query_latency_us")
    expected = active + PANELS * 1000 * load["panel_seed"] + load["ack_including_warm"]
    report["expected"] = expected
    wait_caught_up(c, expected, report.setdefault("drain", []), active, timeout=90)
    eventually(lambda: placement(c)==original)
    record()
    assert trace[-1]["samples_inserted_total"] == expected, trace[-1]
    assert all(trace[-1][k] == 0 for k in ("write_queue_bytes", "shards_under_replicated", "rejected_total", "duplicates_total",
                                          "shards_unavailable")), trace[-1]
    save(args.report, report, "restarting three killed storage processes")
    at = load["start_ms"] / 1000 + WARM + SECONDS
    expr = 'zm_http_requests_total{pool="0",instance="host-0"}[2h]'
    old = query(c.urls[c.selects[0]], expr, at)
    assert len(old) == 1 and len(old[0]["values"]) >= 406
    start = time.monotonic()
    for n in c.stores:
        c.processes[n].send_signal(signal.SIGKILL)
    for n in c.stores:
        assert c.processes.pop(n).wait(timeout=20) == -signal.SIGKILL
    for n in c.stores:
        c.start(n)
    for n in c.stores:
        c.ready(n, timeout=240)
    eventually(c.complete, timeout=90)
    eventually(lambda: query(c.urls[c.selects[1]], expr, at) == old, timeout=60)
    report["old_read_seconds"] = time.monotonic() - start
    ts = int(time.time()) * 1000
    probe = series({"__name__": "restart_probe"}, [(ts, 42)])
    assert write(c.urls[c.inserts[1]], probe)[0] == 204
    assert query(c.urls[c.selects[0]], "restart_probe", ts/1000+1)[0]["value"][1] == "42"
    report["recovery_seconds"] = time.monotonic() - start
    wait_caught_up(c, expected + 1, report.setdefault("recovered_drain", []), active + 1, timeout=90)
    eventually(lambda: placement(c)==original)
    report["placement_restored"] = True
    print("recovery seconds", report["recovery_seconds"], flush=True)
    save(args.report, report, "auditing every recovered raw label set and point")
    audit_cmd = [str(args.sender), "cluster-audit", "-load", str(load_path),
                 "-url", endpoints(c.selects), "-workers", "8"]
    report["audit"] = json.loads(subprocess.check_output(audit_cmd, env=sender_env(c)))
    assert report["audit"]["series_checked"] == active and report["audit"]["samples_checked"] == expected
    report["checks"] = dict(
        offered_and_acked=load["unsent"] == 0 and load["samples"] == rate * SECONDS,
        scheduled_write_p99=load["write"]["p99_ms"] <= 100,
        panel_p99=load["query"]["p99_ms"] <= 2000,
        no_service_errors=not trace[-1]["query_errors_total"],
        complete_panels=(load["queries_in_window"] == SECONDS // 10 * PANELS
                         and load["query"]["failures"] == trace[-1]["incomplete_queries_total"] == 0),
        recovery=report["recovery_seconds"] <= 60,
        all_points_recovered=True,
    )
    if args.move:
        report["checks"]["mixed_during_moves"] = all(
            report["during_moves"][kind]["count"] > 0 for kind in ("write", "query")
        )
    if args.move_probes:
        probe = report["move_probes"]
        report["checks"]["continuous_probes"] = (
            probe["errors"] == 0 and probe["p99_ms"] <= 2000 and
            probe["timeline"][-1]["scheduled_ms"] >= report["stores_removed_ms"] and
            all(any(m["started_ms"] <= row["scheduled_ms"] < m["finished_ms"]
                    for row in probe["timeline"]) for m in report["moves"])
        )
    if args.headroom:
        report["checks"]["above_target_in_window"] = load["confirmed_in_window"] > RATE * SECONDS
        report["checks"]["above_target_including_tail"] = load["ack_per_sec"] > RATE
    report["passed"] = all(report["checks"].values())
    save(args.report, report, "finished")
    print(report["checks"], flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--sender", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--volume", type=Path,
                   help="existing persistent directory for a fresh temporary cluster (default: report directory)")
    p.add_argument("--shards", type=int, default=8)
    p.add_argument("--workers", type=int, default=64)
    p.add_argument("--working-set-mib", type=int, default=2048)
    p.add_argument("--checkpoint-mib-per-sec", type=int, default=80)
    p.add_argument("--transfer-mib-per-sec", type=int, default=48)
    p.add_argument("--commit-batch-us", type=int, default=4000)
    p.add_argument("--headroom", action="store_true", help="also require over 1M/s confirmed, at 10.2M series and 1.02M/s")
    p.add_argument("--move", action="store_true", help="exercise live 3 to 6 to 3 placement changes")
    p.add_argument("--move-after", type=int, default=30, metavar="SECONDS",
                   help="start --move after this much measured traffic has been inserted (default: 30)")
    p.add_argument("--move-probes", action="store_true", help="also check both select routes at 50 ms intervals during reconfiguration")
    args = p.parse_args()
    if not 0 <= args.move_after < SECONDS:
        p.error("--move-after must fall inside the 300-second measurement window")
    if args.move and args.shards < 4:
        p.error("--move requires at least four shards")
    if args.move_probes and not args.move:
        p.error("--move-probes requires --move")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    volume = (args.volume or args.report.parent).resolve()
    if not volume.is_dir() or mount(volume).split()[1] in ("tmpfs", "ramfs"):
        p.error("a persistent test volume is required")
    report = dict(passed=False, binary_sha256=digest(args.binary), sender_sha256=digest(args.sender),
                  host=platform.platform(), scope="one Linux guest, loopback, shared CPU and volume",
                  cpus=os.cpu_count(), shards=args.shards, write_mode="all", copies=3, stores=3, inserts=2, selects=2,
                  active_series=10_200_000 if args.headroom else SERIES, offered=1_020_000 if args.headroom else RATE,
                  indexed_log=True, wal="sync", additional_stores=3 if args.move else 0)
    resources = dict(block_cache_mib=128, working_set_mib=args.working_set_mib,
                     snapshot_entries=65536, snapshot_bytes=192 << 20, request_timeout_ms=18000,
                     query_concurrency=64,
                     checkpoint_mib_per_sec=args.checkpoint_mib_per_sec, commit_batch_us=args.commit_batch_us,
                     transfer_mib_per_sec=args.transfer_mib_per_sec)
    try:
        # Keep this workload off /tmp, which may be a small in-memory mount.
        with tempfile.TemporaryDirectory(prefix="zm-scale-", dir=volume) as root:
            with Cluster(args.binary, root, shards=args.shards, mode="all", resources=resources, extra=report["additional_stores"]) as c:
                c.cfg["indexed_log"] = True
                c.config()
                report["resources"] = c.cfg["resources"]
                load_test(c, args, report)
    except BaseException as e:
        report["failure"] = str(e)[:2048]
        save(args.report, report, "failed during " + report.get("stage", "startup"))
        raise
    if not report["passed"]:
        raise SystemExit("one or more mixed-load criteria failed, see report")


if __name__ == "__main__":
    main()
