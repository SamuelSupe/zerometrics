"""Five-minute RF3 workload with two equal tenants, real S3 archival and full recovery checks."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlencode

from run import placement, Cluster, digest, eventually, series, snapshot, wait_caught_up
from device import device_for, mount, process_usage, resource_limits, stats
from durability import async_drained
from stability import stability
import tenancy
from multi import get, raw, request, values
from objects import minio, status

TENANTS = ("101", "202")
ACTIVE, RATE, WARM, DURATION = 10_000_000, 1_000_000, 10, 300
PANELS, BATCH, STEP, WINDOWS = 25, 2000, 120, 3
METRIC = "zm_http_requests_total"
# Allow the second and third publications to finish, then use the same
# window at the same scheduled offset for both databases.
HISTORY_OFFSETS = (0, 130, 250)


def write_json(path, report):
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps(report, indent=2) + "\n")
    tmp.replace(path)


def update(args, report, stage):
    report["stage"] = stage
    write_json(args.report, report)
    print(time.strftime("%H:%M:%S"), stage, flush=True)


def distribution(microseconds):
    ordered = sorted(x for x in microseconds if x > 0)
    if not ordered:
        return dict(attempts=0)
    n = len(ordered)
    return dict(attempts=n, max_ms=ordered[-1]/1000,
                **{f"p{p}_ms": ordered[math.ceil(n*p/100)-1]/1000 for p in (50, 95, 99)})


def guest_stats():
    # The workload shares its guest with MinIO and other tasks. These
    # cumulative OS counters also work on virtiofs without a block device.
    with Path("/proc/stat").open() as proc:
        cpu = list(map(int, proc.readline().split()[1:9]))
    ticks = os.sysconf("SC_CLK_TCK")
    row = dict(cpu_seconds=(sum(cpu[:3])+sum(cpu[5:7]))/ticks, iowait_seconds=cpu[4]/ticks,
               cgroup=process_usage())
    for line in Path("/proc/vmstat").read_text().splitlines():
        key, count = line.split()
        if key in ("pswpin", "pswpout", "pgmajfault", "oom_kill"):
            row[key] = int(count)
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith(("MemAvailable:", "SwapFree:")):
            row["available_kib" if line.startswith("Mem") else "swap_free_kib"] = int(line.split()[1])
    return row


def runtime_workers(value):
    count = int(value)
    if not 1 <= count <= len(os.sched_getaffinity(0)):
        raise argparse.ArgumentTypeError("runtime workers must fit the CPU affinity mask")
    return count


def record_parallelism(report, servers, senders):
    """Check the actual child processes before the timed workload starts."""
    workers = report.get("runtime_workers")
    if workers is None:
        return
    cpus = report["cpu_ids"] = sorted(os.sched_getaffinity(0))
    children = report["runtime_settings"] = {}
    processes = dict(servers)
    processes.update({f"sender-{t}": p for t, p in senders.items()})
    for name, process in processes.items():
        assert sorted(os.sched_getaffinity(process.pid)) == cpus, name
        keys = ["GOMAXPROCS"]
        if name in servers and report["write_mode"] != "asynchronous":
            keys.append("TOKIO_WORKER_THREADS")
        # Only these settings may enter a report. Other inherited variables
        # include the sender's path to its tenant credentials.
        # A freshly exec'd sender can briefly expose an empty environ.
        path = Path(f"/proc/{process.pid}/environ")
        fields = eventually(path.read_bytes, timeout=2)
        settings = children[name] = {}
        for field in fields.split(b"\0"):
            key, _, value = field.partition(b"=")
            name_in_env = os.fsdecode(key)
            if name_in_env in keys:
                settings[name_in_env] = int(value)
        assert settings == dict.fromkeys(keys, workers), (name, settings)


def history_windows(args, report):
    # Keep the first archive seed writable throughout registration. Arrival
    # on a 120s boundary must not arbitrarily cut the requested lead short.
    lead = args.registration_lead_s
    base = math.ceil((time.time()-7200+lead)/STEP)*STEP
    ends = report["history_ends"] = [base+j*STEP for j in range(WINDOWS)]
    if args.split_history:
        report["history_offsets_s"] = HISTORY_OFFSETS
    wait = max(0, base+7200-min(lead+75, max(lead, 265))-time.time())
    if wait:
        report["alignment_wait_s"] = wait
        update(args, report, "aligning registration with the first cold window")
        time.sleep(wait)
    report["registration_lead_s"] = round(base+7200-time.time(), 3)
    return ends


def configure(c, store, args):
    tier = dict(name="two", interval=f"{STEP}s", retention="30d",
                storage=dict(type="object", evict_after="2h"),
                rules=[dict(metric=METRIC, kind="counter", stats=["count", "last", "increase"])])
    tenants = [dict(id=t, name="trial"+t, storage_binding="cold",
                    quotas=dict(samples_per_second=10_000_000, registered_series=6_000_000,
                                concurrent_queries=64, cold_read_requests=4096),
                    policy=dict(backfill_window="2h", raw_retention="1d", tiers=[tier])) for t in TENANTS]
    if args.no_sample_rate_limit:
        for tenant in tenants:
            del tenant["quotas"]["samples_per_second"]
    if args.raw_objects:
        for tenant in tenants:
            tenant["policy"]["raw_storage"] = dict(type="object", evict_after="2h")
    c.cfg.update(indexed_log=True, grouped_log=args.grouped_log, tenants=tenants, object_stores={"cold": store},
                 node_resources=dict(index_cache_mib=args.index_cache_mib, disk_cache_gib=1,
                                     archive_block_kib=args.archive_block_kib, archive_max_wait="0s"))
    c.config()


def origin(c, names):
    return ",".join(c.urls[n] for n in names)


def credentials(c, t):
    path = c.root/f"sender-{t}.json"
    path.write_text(json.dumps(dict(id=t, token=tenancy.bearer(t, scope="write read"),
                                    origins=[c.urls[n] for n in c.inserts + c.selects])))
    path.chmod(0o600)
    return dict(os.environ, ZM_BENCH_AUTH=str(path))


def history(t, j, i, pool):
    return int(t)*100_000_000 + pool*10_000 + j*1000 + i


def history_expression(pool):
    return f'sum by (service) (last_over_time({METRIC}{{pool="{pool}"}}[{STEP}s]))'


def check_cold(base, t, ends, j, pool=0, stat="last", *, raw_window=False):
    expr = (history_expression(pool) if raw_window else
            f'sum by (service) ({METRIC}:zm:two:{stat}{{pool="{pool}"}})')
    path = "/api/v1/query?" + urlencode(dict(query=expr, time=ends[j]))
    code, _, data = request(base, path, t)
    assert code == 200, (code, data[:240])
    doc = json.loads(data)
    assert doc["status"] == "success" and not doc.get("isPartial") and not doc.get("warnings") and not doc.get("infos"), data[:240]
    assert doc["data"]["resultType"] == "vector"
    rows = doc["data"]["result"]
    if stat == "last":
        expected = {f"svc-{s}": (ends[j], sum(history(t, j, i, pool) for i in range(s, 1000, 10)))
                    for s in range(10)}
    else:
        # Each service has 100 series and one point per window. Without a
        # created timestamp the first sample establishes the counter baseline.
        total = {"count": 100, "increase": 100_000 if j else 0}[stat]
        expected = {f"svc-{s}": (ends[j], total) for s in range(10)}
    assert len(rows) == len(expected) and all(set(r["metric"]) == {"service"} for r in rows)
    actual = {r["metric"]["service"]: (r["value"][0], float(r["value"][1])) for r in rows}
    assert actual == expected, (t, expr, actual, expected)
    return actual


def ledgers(c):
    result = {}
    for tenant in TENANTS:
        usage, rejects = {}, {}
        for gateway in c.inserts + c.selects:
            state = get(c.urls[gateway], tenant, "status/usage", local="true")
            assert state["ledgerScope"] == "gateway" and state["gateway"] == gateway
            for key, value in state["ledger"].items():
                if key == "rejected":
                    for reason, count in value.items():
                        rejects[reason] = rejects.get(reason, 0) + count
                elif key.endswith("Total") or key in ("concurrentQueries", "reservedBytes", "queuedQueries"):
                    usage[key] = usage.get(key, 0) + value
        result[tenant] = dict(usage, rejected=rejects)
    return result


def archives(c):
    result = {}
    for k, t in enumerate(TENANTS):
        shards = status(c.urls[c.selects[k]], t)["shards"]
        assert len(shards) == c.cfg["virtual_slots"], (t, "slots", len(shards))
        copies = [s["replicaCount"] for s in shards]
        assert copies == [3]*len(shards), (t, "archive replicas per slot", copies)
        shards = [r for s in shards for r in s["replicas"]]
        enabled = sum(s["enabled"] for s in shards)
        assert len(shards) == enabled == c.cfg["virtual_slots"]*3, (t, "archive enabled", enabled, len(shards))
        tiers = [s["tiers"][0] for s in shards]
        result[t] = {key: sum(s[key] for s in shards)
                     for key in ("requests", "downloadedBytes", "uploadedBytes", "cacheHits", "failures",
                                 "remoteBytes", "verified", "pendingUpload", "inFlightReads")}
        result[t].update({key: sum(s[key] for s in tiers)
                          for key in ("remoteOnly", "windows", "published", "localBytes")})
        result[t]["raw"] = {key: sum(s["raw"][key] for s in shards)
                            for key in ("remoteOnly", "remoteBytes", "localBytes")}
        result[t]["min_raw_remote_only"] = min(s["raw"]["remoteOnly"] for s in shards)
        for key in ("approvedRequests", "approvedBytes", "maintenanceRequests", "maintenanceDownloadBytes"):
            if all(key in s for s in shards):
                result[t][key] = sum(s[key] for s in shards)
        result[t]["through"] = min(s["publishedThroughMs"] or 0 for s in tiers)
        result[t]["min_remote_only"] = min(s["remoteOnly"] for s in tiers)
        result[t]["objects"] = sum(len(s["objects"]) for s in shards)
    return result


def monitored_archives(c, errors):
    try:
        return archives(c)
    except (AssertionError, OSError, KeyError, json.JSONDecodeError) as e:
        # A failed observation fails the round, but must not cancel later
        # cold probes or discard the independent client and recovery ledgers.
        errors.append(f"status/archive: {e}"[:256])
        return None


def cold_accounting(report, tenant):
    first, last = report["before"][tenant], report["after"][tenant]
    usage = report["ledgers"][tenant]
    for physical, approved, charged in (("requests", "approvedRequests", "chargedRequestsTotal"),
                                        ("downloadedBytes", "approvedBytes", "chargedColdBytesTotal")):
        delta = last[physical] - first[physical]
        if delta <= 0 or usage[charged] != delta:
            return False
        if approved in last and last[approved] - first[approved] != delta:
            return False
    return True


def cold_probes(c, start, ends, pools, period, split_history):
    def advance(published, errors):
        state = monitored_archives(c, errors)
        return state and all(v["min_remote_only"] >= published+2
                             and (not split_history or v["min_raw_remote_only"] >= published+2)
                             and v["through"] >= ends[published+1]*1000 for v in state.values())

    def probe(t, k, when, j, pool):
        check_cold(c.urls[c.selects[k]], t, ends, j, pool, raw_window=split_history)

    return history_probes(start, ends, pools, period, advance, probe, split_history)


def history_probes(start, ends, pools, period, advance, probe, split_history=False):
    rows = []
    errors = []
    published = 0

    def one(t, k, when, j, pool):
        row = dict(tenant=t, window_end=ends[j], pool=pool, offset_s=round(when-start, 3))
        try:
            probe(t, k, when, j, pool)
        except Exception as e:
            row["error"] = repr(e)[:384]
        row["latency_us"] = int((time.monotonic()-when)*1e6)
        return row

    with ThreadPoolExecutor(8) as workers:
        for wave in range(DURATION//period):
            when = start + wave*period + period/2
            time.sleep(max(0, when-1-time.monotonic()))
            # Do not count the raw fallback as a cold hit. Advance only
            # after publication and eviction on every shard of both tenants.
            if published+1 < len(ends) and time.time() >= ends[published+1]+7200:
                if advance(published, errors):
                    published += 1
            time.sleep(max(0, when-time.monotonic()))
            pool = wave * pools // (DURATION//period)
            window = published
            if split_history:
                target = max(j for j, offset in enumerate(HISTORY_OFFSETS) if when-start >= offset)
                if published < target:
                    # Continue recording diagnostics but reject this round.
                    errors.append(f"window {target} not yet evicted at {when-start:.1f}s")
                window = min(published, target)
            for k, t in enumerate(TENANTS):
                rows.append(workers.submit(one, t, (wave+k) % 2, when, window, pool))
    return [f.result() for f in rows], errors


def sender_file(args, t):
    return args.report.with_suffix(f".{t}.json")


def complete_history(report):
    probes = report["cold_probes"]
    period = report["cold_period"]
    if report["cold"]["failures"] or len(probes) != len(TENANTS)*(DURATION//period):
        return False
    for t in TENANTS:
        tenant = [p for p in probes if p["tenant"] == t]
        if {p["window_end"] for p in tenant} != set(report["history_ends"]):
            return False
        if sorted(p["offset_s"] for p in tenant) != list(range(period//2, DURATION, period)):
            return False
    return all(p["offset_s"]+p["latency_us"]/1e6 < DURATION for p in probes)


def history_sweeps(root, senders, args, report, start, sample, seal):
    if not args.split_history:
        return
    cuts = report["history_cuts"] = []
    for step in range(WINDOWS):
        paths = [root/f"begin-{t}.history-{step}" for t in TENANTS]
        while not all(Path(str(path)+".ready").exists() for path in paths):
            if any(p.poll() is not None for p in senders.values()):
                raise RuntimeError("sender exited during history sweep")
            if time.monotonic()-start > 600:
                raise TimeoutError("historical registration deadline")
            time.sleep(2)
            sample()
            if len(report["trace"]) % 5 == 0:
                update(args, report, f"prefilling raw window {step+1}")
        seal(ACTIVE*(step+1))
        cuts.append(dict(samples=ACTIVE*(step+1), elapsed_s=time.monotonic()-start))
        update(args, report, f"sealed raw window {step+1}")
        release = time.time_ns()//1_000_000+500
        for path in paths:
            write_json(path, release)


def sender_command(args, t, write_base, query_base, offered, ends, barrier):
    return [str(args.sender), "-url", write_base, "-query-url", query_base, "-series", str(ACTIVE//2),
            "-rate", str(offered//2), "-seconds", str(DURATION), "-batch", str(BATCH),
            "-workers", str(args.workers//2), "-warm", str(WARM), "-panels", str(PANELS),
            "-query-period", "10s", "-prepare", "-dense", "-varied", "-fixed-window",
            "-timeline", "-archive-seed", json.dumps(dict(tenant=int(t), pools=args.cold_pools, ends=ends)),
            *(["-split-history"] if args.split_history else []), "-barrier", str(barrier)]


def monitor_senders(senders, start_mono, sample, args, report):
    # The two-second resource sampler must not add a random 0..2 s to
    # replication and disk observations. Check process exit more often
    # only at the deadline, without polling database metrics at 20 Hz.
    finish = start_mono + DURATION
    report["completion_poll_ms"] = 50
    next_sample = time.monotonic() + 2
    while any(p.poll() is None for p in senders.values()):
        now = time.monotonic()
        if now >= next_sample:
            sample()
            next_sample = time.monotonic() + 2
            if len(report["trace"]) % 10 == 0 and finish - next_sample > 0:
                update(args, report, f"timed {now-start_mono:.1f}s")
        else:
            poll = finish-now if now < finish else report["completion_poll_ms"]/1000
            time.sleep(min(next_sample-now, poll))
    report["senders_finished_after_window_s"] = time.monotonic()-finish


def summarize(args, report):
    loads = {t: json.loads(sender_file(args, t).read_text()) for t in TENANTS}
    report["write"] = distribution(x for l in loads.values() for x in l["write_latency_us"])
    report["query"] = distribution(x for l in loads.values() for x in l["query_latency_us"])
    report["cold"] = distribution(r["latency_us"] for r in report["cold_probes"])
    report["cold"]["failures"] = sum("error" in r for r in report["cold_probes"])
    report["loads"] = {t: {k: v for k, v in l.items() if not k.endswith("_latency_us")}
                       for t, l in loads.items()}
    for key in ("samples", "confirmed_in_window", "unsent", "queries_in_window"):
        report[key] = sum(l[key] for l in loads.values())
    report["trailing_acks"] = report["samples"] - report["confirmed_in_window"]
    report["in_window_per_second"] = report["confirmed_in_window"]/DURATION
    report["tail_seconds"] = max(0, max(l["elapsed"] for l in loads.values())-DURATION)
    report["with_tail_per_second"] = report["samples"]/(DURATION+report["tail_seconds"])
    if all(not (l["write"]["failures"] or l["stopped"] or l["unsent"]) for l in loads.values()):
        report["stability"] = stability(loads)
    return loads


def phase_logs(c, args):
    # Retain only benchmark phase timings, never credentials or deployment files.
    phases = re.compile(r"(?:published (?:rollup windows|checkpoint|journal rotation)|"
                        r"using prepared rollup|reclaimed obsolete journals|retrying temporary object probe read|"
                        r"(?:advanced|froze) local checkpoint|sealed inputs for object preview|"
                        r"reclaimed expired snapshots|"
                        r"slow (?:journal barrier|WAL sync|directory authorization)|"
                        r"slow quota group|replica health probe failed|asynchronous replication incomplete|"
                        r"write clock skew or delayed batch|commit deadline, result uncertain)")
    with args.report.with_suffix(".phases.log").open("w") as out:
        for name in c.stores + c.inserts + c.selects:
            path = c.logs.get(name)
            if path and path.exists():
                for line in path.read_text(errors="replace").splitlines():
                    if phases.search(line):
                        print(name, line, file=out)


def benchmark(c, args, report):
    c.launch()
    buffered = args.write_mode == "async"
    status = {name:c.status(name) for name in c.inserts+c.selects}
    assert all(v["write_mode"] == args.write_mode for v in status.values())
    if buffered:
        policy = report["persistence"] = status[c.inserts[0]]["persistence"]
        assert all(v["persistence"] == policy for v in status.values())
        assert policy["acknowledgement"] == "buffered" and policy["wal"] == "async"
        assert policy["sync_copies_at_ack"] == 0 and policy["required_copies"] == 3
        assert policy["flush_interval_ms"] == 1000
        report["configured_flush_interval_s"] = policy["flush_interval_ms"]/1000
    original = placement(c)
    ends = history_windows(args, report)
    seed = math.ceil(4050*report["offered"]/ACTIVE)
    older = args.cold_pools*1000*WINDOWS
    start = time.monotonic()
    device = device_for(c.root)
    trace = report["trace"] = []
    senders = {}
    report["monitor_errors"] = []

    def drained(expected, disk=True):
        sample()
        return async_drained(trace[-1], expected, disk=disk)

    def sample():
        try:
            row = snapshot(c, start)
            row.update(unix_ms=time.time_ns()//1_000_000, device=stats(device), guest=guest_stats(),
                       sender_rss=0, sender_cpu_seconds=0)
            for n, p in c.processes.items():
                for line in Path(f"/proc/{p.pid}/io").read_text().splitlines():
                    key, value = line.split()
                    if key in ("read_bytes:", "write_bytes:"):
                        row["processes"][n][key[:-1]] = int(value)
            for p in senders.values():
                try:
                    fields = Path(f"/proc/{p.pid}/stat").read_text().rsplit(") ", 1)[1].split()
                    row["sender_rss"] += int(fields[21])*os.sysconf("SC_PAGE_SIZE")
                    row["sender_cpu_seconds"] += (int(fields[11])+int(fields[12]))/os.sysconf("SC_CLK_TCK")
                except FileNotFoundError:
                    pass
            trace.append(row)
        except (AssertionError, OSError, KeyError) as e:
            report["monitor_errors"].append(str(e)[:256])
        for name, p in c.processes.items():
            assert p.poll() is None, (name, p.returncode)
        if shutil.disk_usage(c.root).free < 8 << 30:
            raise RuntimeError("less than 8 GiB free on the test volume")

    update(args, report, "registering series and prefilling both tenants")
    sample()
    commands = report["commands"] = {}
    wall = report["barrier"] = {}
    with ExitStack() as stack:
        for k, t in enumerate(TENANTS):
            barrier = c.root/f"begin-{t}"
            cmd = sender_command(args, t, origin(c, c.inserts[k:]+c.inserts[:k]),
                                 origin(c, c.selects[k:]+c.selects[:k]), report["offered"], ends, barrier)
            commands[t] = cmd[:-2]
            out = stack.enter_context(sender_file(args, t).open("w"))
            err = stack.enter_context(args.report.with_suffix(f".{t}.log").open("w"))
            p = subprocess.Popen(cmd, stdout=out, stderr=err, env=credentials(c, t))
            senders[t] = p
            stack.enter_context(p)
            stack.callback(lambda p=p: p.kill() if p.poll() is None else None)

        def seal(expected):
            wait_caught_up(c, expected, [], ACTIVE, timeout=90)
            if buffered:
                eventually(lambda: drained(expected), timeout=90)
            c.admin("checkpoint", "--admin-timeout", "90s", timeout=100)

        record_parallelism(report, c.processes, senders)
        history_sweeps(c.root, senders, args, report, start, sample, seal)

        def prepared():
            for t, p in senders.items():
                if p.poll() is not None:
                    raise RuntimeError(f"tenant {t} sender exited {p.returncode} during preparation")
            return all((c.root/f"begin-{t}.writer").exists() for t in TENANTS)

        while not prepared():
            if time.monotonic()-start > max(300, args.registration_lead_s+60):
                raise TimeoutError("series registration deadline")
            time.sleep(2)
            sample()
            if len(trace) % 5 == 0:
                update(args, report, "preparing both tenants")
        report["prefill_s"] = time.monotonic()-start
        if buffered:
            prefilled = ACTIVE + 2*PANELS*1000*seed + 2*older
            eventually(lambda: drained(prefilled), timeout=90)
            report["drained_prefill"] = trace[-1]["unix_ms"]
        update(args, report, "waiting for remote-only data on every shard")
        while True:
            prepared()
            if time.monotonic()-start-report["prefill_s"] > max(298, args.registration_lead_s+90):
                raise TimeoutError("archive did not become ready")
            if time.time() >= ends[0]+7200:
                state = report["before"] = monitored_archives(c, report["monitor_errors"])
                if state and all(s["min_remote_only"] >= 1 and s["through"] >= ends[0]*1000
                                 and (not args.split_history or s["min_raw_remote_only"] >= 1)
                                 for s in state.values()):
                    break
            time.sleep(2)
            sample()
        deadline = time.time_ns()//1_000_000 + 1300
        wall["measured_start_ms"] = deadline + WARM*1000
        start_mono = time.monotonic() + wall["measured_start_ms"]/1000 - time.time()
        for t in TENANTS:
            path = c.root/f"begin-{t}"
            write_json(path, deadline)
        update(args, report, "warmup and five-minute timed traffic")
        with ThreadPoolExecutor(1) as pool:
            probes = pool.submit(cold_probes, c, start_mono, ends, args.cold_pools, args.cold_period,
                                 args.split_history)
            monitor_senders(senders, start_mono, sample, args, report)
            report["cold_probes"], errors = probes.result()
            report["monitor_errors"].extend(errors)
        assert all(p.returncode == 0 for p in senders.values())
    report["after"] = monitored_archives(c, report["monitor_errors"])
    sample()
    loads = summarize(args, report)
    update(args, report, "checking replication and object publication")
    print({k: report[k] for k in ("samples", "confirmed_in_window", "unsent", "write", "query", "cold")}, flush=True)
    for t, l in loads.items():
        assert l["ack_including_warm"] == l["issued_including_warm"] and not l["write"]["failures"], t
        assert abs(l["measured_start_ms"]-wall["measured_start_ms"]) <= 1
        assert l["prepared"] and l["dense"] and l["varied"] and l["panel_seed"] == seed
    expected = report["expected"] = ACTIVE + 2*PANELS*1000*seed + 2*older + sum(
        l["ack_including_warm"] for l in loads.values())
    wait_caught_up(c, expected, report.setdefault("drain", []), ACTIVE, timeout=90)
    if buffered:
        eventually(lambda: drained(expected, False), timeout=90)
        report["replicated_after_window_s"] = time.monotonic()-start_mono-DURATION
        eventually(lambda: drained(expected), timeout=120)
        report["on_disk_after_window_s"] = time.monotonic()-start_mono-DURATION
        report["drained_wal"] = trace[-1]["unix_ms"]
    if "storage_wal_retiring_slots" in trace[-1]:
        def reclaimed():
            sample()
            return trace[-1]["storage_wal_retiring_slots"] == 0

        eventually(reclaimed, timeout=90)
        report["wal_reclaimed_after_window_s"] = time.monotonic()-start_mono-DURATION
    if report["after"] is None:
        report["after"] = eventually(lambda: archives(c))
    report["ledgers"] = ledgers(c)
    for t in TENANTS:
        ledger = report["ledgers"][t]
        assert ledger["reservedBytes"] == ledger["concurrentQueries"] == 0, ledger
        written = ACTIVE//2 + PANELS*1000*seed + older + loads[t]["ack_including_warm"]
        assert not ledger["rejected"]
        assert ledger["chargedSamplesTotal"] == (0 if args.no_sample_rate_limit else written), ledger
        if buffered:
            assert trace[-1]["applied_by_tenant"][t] == written
    assert trace[-1]["samples_inserted_total"] == expected, (trace[-1], expected)
    eventually(lambda: all(s["min_remote_only"] >= WINDOWS and
                           (not args.split_history or s["min_raw_remote_only"] >= WINDOWS)
                           for s in archives(c).values()), timeout=90)
    report["settled"] = archives(c)
    for t in TENANTS:
        for j in range(WINDOWS):
            check_cold(c.urls[c.selects[0]], t, ends, j)
    if buffered:
        time.sleep(2)
        assert drained(expected)
        report["crash_after_window_s"] = time.monotonic()-start_mono-DURATION
    update(args, report, "restarting all three killed stores")
    begin = time.monotonic()
    for n in c.stores:
        c.processes[n].send_signal(signal.SIGKILL)
    for n in c.stores:
        assert c.processes.pop(n).wait(timeout=20) == -signal.SIGKILL
    for n in c.stores:
        c.start(n)
    for n in c.stores:
        c.ready(n, timeout=300)
    eventually(c.complete, timeout=90)
    if args.split_history:
        # Use the same two previously unprobed pool/window pairs as the VM
        # restart check. Keep the extra rollup and write probes separate.
        for k, t in enumerate(TENANTS):
            check_cold(c.urls[c.selects[k]], t, ends, WINDOWS-1, args.cold_pools-1, raw_window=True)
        report["history_ready_s"] = time.monotonic()-begin
    for j, t in enumerate(TENANTS):
        q = c.urls[c.selects[j]]
        check_cold(q, t, ends, WINDOWS-1)
        now = int(time.time())
        assert raw(c.urls[c.inserts[j]], t, series({"__name__": "restart_probe"},
                                                  [(now*1000, int(t))]))[0] == 204
        eventually(lambda: values(q, t, "restart_probe", time=now+1)[0]["value"][1] == t, timeout=20)
    report["recovery_seconds"] = time.monotonic()-begin
    report["recovered_ledgers"] = ledgers(c)
    for t, ledger in report["recovered_ledgers"].items():
        assert ledger["chargedSamplesTotal"] == report["ledgers"][t]["chargedSamplesTotal"] + (
            0 if args.no_sample_rate_limit else 1)
        assert not ledger["rejected"]
    wait_caught_up(c, expected+2, report.setdefault("recovered_drain", []), ACTIVE+2, timeout=90)
    if buffered:
        # Storage WAL counters restart at zero. Keep these post-crash
        # observations out of the monotonic pre-crash trace.
        def durable_probe():
            row = snapshot(c, start)
            if async_drained(row, expected+2):
                report["recovered_flush"] = row
                return True
            return False
        eventually(durable_probe, timeout=30)
    eventually(lambda: placement(c)==original)
    update(args, report, "checking all recovered labels, timestamps and values")
    report["audit"] = {}
    report["recovered_rollups"] = []
    for k, t in enumerate(TENANTS):
        for pool in sorted({0, args.cold_pools-1}):
            for j in range(WINDOWS):
                for stat in ("count", "increase"):
                    actual = check_cold(c.urls[c.selects[k]], t, ends, j, pool, stat)
                    report["recovered_rollups"].append(dict(tenant=t, pool=pool, window=j, stat=stat, rows=actual))
        cmd = [str(args.sender), "cluster-audit", "-load", str(sender_file(args, t)),
               "-url", origin(c, c.selects), "-workers", "8"]
        audit = json.loads(subprocess.check_output(cmd, env=credentials(c, t)))
        assert audit["series_checked"] == ACTIVE//2
        assert audit["samples_checked"] == ACTIVE//2 + PANELS*1000*seed + loads[t]["ack_including_warm"]
        assert audit["older_samples_checked"] == audit["archived_values_checked"] == older
        report["audit"][t] = audit
        write_json(args.report, report)
    report["native_processes"] = min(row["zerolang_enabled"] for row in trace)
    report["checks"] = dict(
        full_monitoring=not report["monitor_errors"],
        all_offers_confirmed=report["samples"] == report["offered"]*DURATION and not report["unsent"],
        hot_queries=report["queries_in_window"] == PANELS*2*(DURATION//10) and all(
            not l["query"]["failures"] for l in loads.values()),
        cold_queries=complete_history(report),
        cold_io=all(report["after"][t]["downloadedBytes"] > report["before"][t]["downloadedBytes"]
                    and report["after"][t]["uploadedBytes"] > report["before"][t]["uploadedBytes"]
                    and report["after"][t]["remoteOnly"] > report["before"][t]["remoteOnly"]
                    and report["after"][t]["failures"] == report["before"][t]["failures"] for t in TENANTS),
        clean_queues=all(trace[-1][field] == 0 for field in (
            "write_queue_bytes", "rejected_total", "duplicates_total", "query_errors_total",
            "incomplete_queries_total")),
        wal_reclaimed=trace[-1].get("storage_wal_retiring_slots", 0) == 0,
        raw_archived=not args.split_history or all(
            s["min_raw_remote_only"] >= WINDOWS for s in report["after"].values()),
        cold_accounting=all(cold_accounting(report, t) for t in TENANTS),
        full_recovery=True)
    if buffered:
        report["checks"]["async_drain"] = async_drained(trace[-1], expected)
    report["target_in_window"] = report["in_window_per_second"] >= RATE
    if report["offered"] > RATE:
        report["checks"]["strict_window"] = (report["target_in_window"]
                                             and report["with_tail_per_second"] >= RATE)
    report["passed"] = all(report["checks"].values())
    update(args, report, "completed")
    print(report["checks"], flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--sender", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--write-mode", choices=("all","async"), default="all")
    rates = p.add_mutually_exclusive_group()
    rates.add_argument("--headroom", action="store_true", help="offer 1.02M/s to check strict in-window ACK rate")
    rates.add_argument("--offered", type=int, default=RATE, help="combined samples/s for headroom and capacity runs")
    p.add_argument("--registration-lead-s", type=int, default=90, choices=range(90, 601), metavar="90..600")
    p.add_argument("--cold-period", type=int, choices=(2, 10), default=2,
                   help="seconds between pairs of timestamped cold queries")
    p.add_argument("--cold-pools", type=int, default=ACTIVE//2000, help="pools of 1000 active series per tenant")
    p.add_argument("--workers", type=int, default=96, help="total across the two tenants")
    p.add_argument("--runtime-workers", type=runtime_workers,
                   help="set Tokio and Go parallelism per server and Go parallelism per sender")
    p.add_argument("--raw-objects", action="store_true", help="archive both raw data and rollup windows")
    p.add_argument("--no-sample-rate-limit", action="store_true",
                   help="isolate the synchronous per-request rate ledger cost in a separate async trial")
    p.add_argument("--split-history", action="store_true",
                   help="seal raw sweeps separately and issue last_over_time against evicted raw data")
    p.add_argument("--grouped-log", action=argparse.BooleanOptionalAction, default=True,
                   help="use grouped WAL records and paged admission indexes in the new test volumes")
    p.add_argument("--index-cache-mib", type=int, default=64, help="per-store OpenDAL index budget")
    p.add_argument("--archive-block-kib", type=int, default=512, help="target size for a cold block")
    p.add_argument("--commit-batch-us", type=int, default=4000)
    p.add_argument("--max-ingest-mib", type=int, default=256,
                   help="ingestion byte budget per process (production default, including waiting requests)")
    p.add_argument("--checkpoint-mib-per-sec", type=int, default=80)
    p.add_argument("--block-cache-mib", type=int, default=128,
                   help="per-store decoded blocks and validated window results")
    p.add_argument("--working-set-mib", type=int, default=2048,
                   help="per-store soft budget for local WAL entries and mutable heads")
    args = p.parse_args()
    if not __debug__:
        p.error("run with assertions enabled")
    if args.runtime_workers:
        os.environ["GOMAXPROCS"] = str(args.runtime_workers)
    if args.no_sample_rate_limit and args.write_mode != "async":
        p.error("rate ledger diagnostics require per-tenant RF3 application counters in async mode")
    if not 1 <= args.cold_pools <= ACTIVE//2000:
        p.error("cold pools must be drawn from the active series")
    if args.split_history and (not args.raw_objects or args.cold_pools != ACTIVE//2000):
        p.error("separate raw history needs --raw-objects and the full active set")
    if args.workers < 2 or args.workers % 2:
        p.error("--workers must be positive and even")
    if args.offered % (2*BATCH) or not RATE <= args.offered <= ACTIVE:
        p.error("use a multiple of two batches between 1M/s and 10M/s")
    if "orbstack" not in platform.release().lower():
        p.error("run in OrbStack")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    volume = args.report.parent.resolve()
    os.environ["RUST_LOG"] = ("zerometrics=info,zerometrics::cluster::volume=debug,"
                              "zerometrics::cluster::repair=debug,zerometrics::cluster::client=debug,"
                              "zerometrics::cluster::snapshot=debug,"
                              "zerometrics::cluster::volume::wal=debug,"
                              "zerometrics::storage::rollup::worker=debug,zerometrics::storage::object::backend=debug")
    if mount(volume).split()[1] in ("tmpfs", "ramfs"):
        p.error("require a persistent test volume")
    resources = dict(block_cache_mib=args.block_cache_mib, max_ingest_mib=args.max_ingest_mib,
                     working_set_mib=args.working_set_mib, snapshot_entries=65536,
                     snapshot_bytes=192 << 20, request_timeout_ms=18000,
                     query_concurrency=64, checkpoint_mib_per_sec=args.checkpoint_mib_per_sec,
                     commit_batch_us=args.commit_batch_us, transfer_mib_per_sec=48)
    report = dict(passed=False, binary_sha256=digest(args.binary), sender_sha256=digest(args.sender),
                  host=platform.platform(), filesystem=mount(volume).split()[1], cpus=os.cpu_count(),
                  scope="one guest, shared volume, OpenDAL S3 / ephemeral MinIO",
                  resource_limits=resource_limits(),
                  sample_rate_limit_per_tenant=None if args.no_sample_rate_limit else 10_000_000,
                  copies=3, write_mode=args.write_mode, wal="async" if args.write_mode=="async" else "sync",
                  stores=3, shards=8, inserts=2, selects=2,
                  indexed_log=True, grouped_log=args.grouped_log, split_history=args.split_history,
                  active_series=ACTIVE, offered=1_020_000 if args.headroom else args.offered, duration=DURATION,
                  cold_pools=args.cold_pools, cold_period=args.cold_period, workers=args.workers, batch=BATCH, panels=PANELS,
                  warm=WARM, process_cpus=len(os.sched_getaffinity(0)), page_bytes=os.sysconf("SC_PAGE_SIZE"))
    try:
        with tempfile.TemporaryDirectory(prefix="zm-tiered-", dir=volume) as root, minio(Path(root)) as store:
            with Cluster(args.binary, root, shards=8, slots=8, mode=args.write_mode, resources=resources,
                         policy={"wal": report["wal"]}) as c:
                if args.runtime_workers:
                    c.runtime_env.update(GOMAXPROCS=str(args.runtime_workers), TOKIO_WORKER_THREADS=str(args.runtime_workers))
                    report["runtime_workers"] = args.runtime_workers
                configure(c, store, args)
                report.update(tenants=c.cfg["tenants"], resources=c.cfg["resources"],
                              node_resources=c.cfg["node_resources"])
                try:
                    benchmark(c, args, report)
                finally:
                    phase_logs(c, args)
    except BaseException as e:
        report["failure"] = str(e)[:2048]
        update(args, report, "failed during "+report.get("stage", "startup"))
        raise
    if not report["passed"]:
        raise SystemExit("incomplete workload, see report")


if __name__ == "__main__":
    main()
