"""Five-minute VictoriaMetrics cluster reference for tiered.py. Run on an isolated guest volume."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import platform
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import tiered as workload
from device import device_for, mount, resource_limits, stats
from e2e import loopback_addrs
from run import digest, eventually
from tiered import ACTIVE, BATCH, DURATION, PANELS, RATE, TENANTS, WARM, WINDOWS, update


def fetch(url):
    with urlopen(url, timeout=30) as response:
        return response.read()


def counters(base):
    data = {}
    for line in fetch(base+"/metrics").decode().splitlines():
        if line.startswith('vm_rows{type="storage/'):
            key, count = line.rsplit(" ", 1)
            part = key.split('"')[1].split("/")[1]
            data["storage_rows_"+part] = int(float(count))
            continue
        name = line.split("{", 1)[0].split(" ", 1)[0]
        if not name.startswith(("vm_rows_", "vm_rpc_rows_", "vm_rpc_vmstorage_is_reachable",
                                "vm_pending_rows", "vm_slow_row_inserts_",
                                "vm_concurrent_insert_", "vm_new_timeseries_created_", "vm_incomplete_",
                                "vm_cache_entries", "vm_cache_size_", "vm_partial_", "vm_protoparser_rows_",
                                "vm_http_request_errors_")):
            continue
        labels, value = line.rsplit(" ", 1)
        if name.startswith("vm_cache_") and "storage/tsid" not in labels:
            continue
        data[name] = data.get(name, 0) + int(float(value))
    return data


def disk_rows(storage):
    return storage["storage_rows_small"] + storage["storage_rows_big"]


def resources(proc):
    fields = Path(f"/proc/{proc.pid}/stat").read_text().rsplit(") ", 1)[1].split()
    row = dict(rss_bytes=int(fields[21])*os.sysconf("SC_PAGE_SIZE"),
               cpu_seconds=(int(fields[11])+int(fields[12])) / os.sysconf("SC_CLK_TCK"))
    for line in Path(f"/proc/{proc.pid}/io").read_text().splitlines():
        key, value = line.split()
        if key in ("read_bytes:", "write_bytes:"):
            row[key[:-1]] = int(value)
    return row


class Reference:
    stores = ("store-0", "store-1", "store-2")
    inserts = ("insert-0", "insert-1")
    selects = ("select-0", "select-1")

    def __init__(self, args, root):
        names = self.stores+self.inserts+self.selects
        listen = loopback_addrs(len(names)+2*len(self.stores))
        self.address = dict(zip(names, listen))
        self.urls = {n: "http://"+a for n, a in self.address.items()}
        write, read = listen[-6:-3], listen[-3:]
        self.root = root
        self.bins = {role: (args.vm_dir/f"vm{role}-prod").resolve() for role in ("storage", "insert", "select")}
        self.processes = {}
        self.commands = {}
        for name in names:
            if name in self.stores:
                k = self.stores.index(name)
                cmd = [str(self.bins["storage"]), "-storageDataPath="+str(root/name),
                       "-vminsertAddr="+write[k], "-vmselectAddr="+read[k], "-retentionPeriod=1d",
                       "-dedup.minScrapeInterval=1ms", "-inmemoryDataFlushInterval=1s",
                       "-memory.allowedBytes=3GiB"]
                if args.tsid_mib:
                    cmd.append(f"-storage.cacheSizeStorageTSID={args.tsid_mib}MiB")
                if args.global_index:
                    cmd.append("-disablePerDayIndex")
            elif name in self.inserts:
                cmd = [str(self.bins["insert"]), "-storageNode="+",".join(write), "-replicationFactor=3",
                       "-disableRerouting", "-disableReroutingOnUnavailable", "-memory.allowedBytes=256MiB"]
            else:
                cmd = [str(self.bins["select"]), "-storageNode="+",".join(read), "-replicationFactor=3",
                       "-dedup.minScrapeInterval=1ms", "-search.denyPartialResponse", "-search.latencyOffset=0s",
                       "-search.maxConcurrentRequests=64", "-search.maxQueryDuration=30s",
                       "-memory.allowedBytes=512MiB"]
            self.commands[name] = cmd+["-httpListenAddr="+self.address[name]]

    def start(self, name):
        with (self.root/(name+".log")).open("ab") as log:
            self.processes[name] = subprocess.Popen(self.commands[name], stdout=log, stderr=log, cwd=self.root)

    def check(self):
        for n, p in self.processes.items():
            if p.poll() is not None:
                tail = (self.root/(n+".log")).read_text(errors="replace")[-800:]
                raise RuntimeError(f"{n} exited {p.returncode}: {tail}")

    def ready(self):
        self.check()
        # /health can be OK before a single storage socket is connected.
        return all(fetch(base+"/health").strip() == b"OK" for base in self.urls.values()) and all(
            counters(self.urls[n]).get("vm_rpc_vmstorage_is_reachable", 0) == len(self.stores)
            for n in self.inserts)

    def launch(self):
        for n in self.commands:
            self.start(n)
        eventually(self.ready, timeout=90)

    def restart(self):
        for n in self.stores:
            self.processes[n].kill()
        for n in self.stores:
            assert self.processes.pop(n).wait(timeout=30) == -signal.SIGKILL
        for n in self.stores:
            self.start(n)
        eventually(self.ready, timeout=180)

    def close(self):
        for p in self.processes.values():
            if p.poll() is None:
                p.terminate()
        for p in self.processes.values():
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def bases(self, role, t, start=0):
        ns = self.inserts if role == "insert" else self.selects
        return ",".join(self.urls[n]+f"/{role}/{t}/prometheus" for n in ns[start:]+ns[:start])

    def history(self, t, k, ends, j, pool):
        expr = workload.history_expression(pool)
        base = self.urls[self.selects[k]]+f"/select/{t}/prometheus"
        doc = json.loads(fetch(base+"/api/v1/query?"+urlencode(dict(query=expr, time=ends[j]))))
        assert doc["status"] == "success" and not doc.get("isPartial") and not doc.get("warnings") and not doc.get("infos")
        assert doc["data"]["resultType"] == "vector"
        rows = doc["data"]["result"]
        assert len(rows) == 10 and all(set(r["metric"]) == {"service"} for r in rows)
        actual = {r["metric"]["service"]: (r["value"][0], float(r["value"][1])) for r in rows}
        expected = {f"svc-{s}": (ends[j], sum(workload.history(t, j, i, pool) for i in range(s, 1000, 10)))
                    for s in range(10)}
        assert actual == expected, (t, j, pool, actual, expected)
        return True


def benchmark(c, args, report):
    env = os.environ.copy()
    env.pop("ZM_BENCH_AUTH", None)
    report.update(binary_sha256={n: digest(p) for n, p in c.bins.items()},
                  versions={n: subprocess.check_output([str(p), "-version"], text=True).strip()
                            for n, p in c.bins.items()}, cluster_commands=c.commands)
    update(args, report, "starting empty VictoriaMetrics cluster")
    c.launch()
    ends = workload.history_windows(args, report)
    start = time.monotonic()
    device = device_for(c.root)
    senders = {}
    trace = report["trace"] = []
    report["monitor_errors"] = []

    def sample():
        c.check()
        row = dict(t=round(time.monotonic()-start, 3), unix_ms=time.time_ns()//1_000_000,
                   device=stats(device), guest=workload.guest_stats(), processes={}, counters={},
                   sender_rss=0, sender_cpu_seconds=0)
        for n, p in c.processes.items():
            row["processes"][n] = resources(p)
            row["counters"][n] = counters(c.urls[n])
        for p in senders.values():
            try:
                proc = resources(p)
                row["sender_rss"] += proc["rss_bytes"]
                row["sender_cpu_seconds"] += proc["cpu_seconds"]
            except FileNotFoundError:
                pass
        trace.append(row)
        return row

    def settled(expected):
        m = sample()["counters"]
        return all(m[n]["vm_rows_added_to_storage_total"] == expected and
                   m[n].get("vm_rows_ignored_total", 0) == m[n].get("vm_pending_rows", 0) == 0
                   for n in c.stores) and all(
            not value for n in c.inserts for key, value in m[n].items()
            if key.startswith(("vm_rpc_rows_pending", "vm_rpc_rows_dropped", "vm_rpc_rows_incompletely_replicated")))

    def persisted(expected):
        if not settled(expected):
            return False
        return all(disk_rows(trace[-1]["counters"][n]) == expected for n in c.stores)

    seed = math.ceil(4050*report["offered"]/ACTIVE)
    older = args.cold_pools*1000*WINDOWS
    prefilled = ACTIVE + 2*PANELS*1000*seed + 2*older
    commands = report["commands"] = {}
    update(args, report, "registering series and prefilling both tenants")
    sample()
    with ExitStack() as stack:
        for k, t in enumerate(TENANTS):
            cmd = workload.sender_command(args, t, c.bases("insert", t, k), c.bases("select", t, k),
                                          report["offered"], ends, c.root/f"begin-{t}")
            commands[t] = cmd[:-2]
            out = stack.enter_context(workload.sender_file(args, t).open("w"))
            err = stack.enter_context(args.report.with_suffix(f".{t}.log").open("w"))
            p = subprocess.Popen(cmd, stdout=out, stderr=err, env=env)
            senders[t] = stack.enter_context(p)
            stack.callback(lambda p=p: p.kill() if p.poll() is None else None)

        workload.record_parallelism(report, c.processes, senders)
        workload.history_sweeps(c.root, senders, args, report, start, sample,
                                lambda n: eventually(lambda: persisted(n), timeout=120))
        while not all((c.root/f"begin-{t}.writer").exists() for t in TENANTS):
            if any(p.poll() is not None for p in senders.values()):
                raise RuntimeError("sender exited during registration")
            if time.monotonic()-start > 600:
                raise TimeoutError("series registration deadline")
            time.sleep(2)
            sample()
            if len(trace) % 5 == 0:
                update(args, report, "preparing both tenants")
        report["prefill_s"] = time.monotonic()-start
        eventually(lambda: persisted(prefilled), timeout=90)
        update(args, report, "waiting for the first history window")
        while time.time() < ends[0]+7200:
            time.sleep(2)
            sample()
        for k, t in enumerate(TENANTS):
            eventually(lambda: c.history(t, k, ends, 0, 0), timeout=30)
        deadline = time.time_ns()//1_000_000 + 1300
        measured = deadline + WARM*1000
        report["barrier"] = dict(measured_start_ms=measured)
        start_mono = time.monotonic() + measured/1000 - time.time()
        for t in TENANTS:
            workload.write_json(c.root/f"begin-{t}", deadline)
        update(args, report, "warmup and five-minute timed traffic")
        with ThreadPoolExecutor(1) as pool:
            probes = pool.submit(workload.history_probes, start_mono, ends, args.cold_pools, args.cold_period,
                                 lambda *_: True, lambda t, k, when, j, group: c.history(t, k, ends, j, group),
                                 args.split_history)
            workload.monitor_senders(senders, start_mono, sample, args, report)
            report["cold_probes"], errors = probes.result()
            report["monitor_errors"].extend(errors)
        assert all(p.returncode == 0 for p in senders.values())
    loads = workload.summarize(args, report)
    update(args, report, "checking replication and storage queues")
    for t, load in loads.items():
        assert load["ack_including_warm"] == load["issued_including_warm"] and not load["write"]["failures"], t
        assert abs(load["measured_start_ms"]-measured) <= 1 and load["panel_seed"] == seed
    expected = report["expected"] = prefilled + sum(l["ack_including_warm"] for l in loads.values())
    eventually(lambda: settled(expected), timeout=90)
    report["replicated_after_window_s"] = time.monotonic()-start_mono-DURATION
    # The receiver's pending queue can be empty while immutable parts still
    # reside only in RAM. Observe the on-disk row counts before the crash.
    eventually(lambda: persisted(expected), timeout=120)
    report["on_disk_after_window_s"] = time.monotonic()-start_mono-DURATION
    time.sleep(2)
    assert persisted(expected)
    report["crash_after_window_s"] = time.monotonic()-start_mono-DURATION
    update(args, report, "restarting all three killed stores")
    begin = time.monotonic()
    c.restart()
    report["reopened_rows"] = {n: disk_rows(counters(c.urls[n])) for n in c.stores}
    assert all(count == expected for count in report["reopened_rows"].values()), report["reopened_rows"]
    for k, t in enumerate(TENANTS):
        eventually(lambda: c.history(t, k, ends, WINDOWS-1, args.cold_pools-1), timeout=90)
    report["recovery_seconds"] = time.monotonic()-begin
    update(args, report, "checking all recovered labels, timestamps and values")
    report["audit"] = {}
    for t in TENANTS:
        cmd = [str(args.sender), "cluster-audit", "-load", str(workload.sender_file(args, t)),
               "-url", c.bases("select", t), "-workers", "8", "-raw-only"]
        audit = json.loads(subprocess.check_output(cmd, env=env))
        assert audit["series_checked"] == ACTIVE//2 and audit["older_samples_checked"] == older
        assert audit["samples_checked"] == ACTIVE//2 + PANELS*1000*seed + loads[t]["ack_including_warm"]
        report["audit"][t] = audit
        workload.write_json(args.report, report)
    report["checks"] = dict(
        full_monitoring=not report["monitor_errors"], all_replicas_received=True, full_recovery=True,
        all_offers_confirmed=report["samples"] == report["offered"]*DURATION and not report["unsent"],
        hot_queries=report["queries_in_window"] == PANELS*2*(DURATION//10) and all(
            not l["query"]["failures"] for l in loads.values()),
        cold_queries=workload.complete_history(report))
    report["target_in_window"] = report["in_window_per_second"] >= RATE
    if report["offered"] > RATE:
        report["checks"]["strict_window"] = (report["target_in_window"]
                                             and report["with_tail_per_second"] >= RATE)
    report["passed"] = all(report["checks"].values())
    update(args, report, "completed")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--vm-dir", type=Path, required=True, help="directory with official vm{storage,insert,select}-prod")
    p.add_argument("--sender", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--workers", type=int, default=96)
    p.add_argument("--runtime-workers", type=workload.runtime_workers,
                   help="set Go parallelism per server and sender, matching tiered.py")
    p.add_argument("--registration-lead-s", type=int, default=90, choices=range(90, 601), metavar="90..600")
    p.add_argument("--offered", type=int, default=RATE)
    p.add_argument("--tsid-mib", type=int, default=0, help="per-store TSID cache override, 0 uses VM default")
    p.add_argument("--global-index", action="store_true", help="use VM's global index for a fixed series set")
    p.add_argument("--split-history", action="store_true",
                   help="wait for each raw history sweep to reach disk before starting the next")
    args = p.parse_args()
    args.cold_period, args.cold_pools = 2, ACTIVE//2000
    if not __debug__ or "orbstack" not in platform.release().lower():
        p.error("requires OrbStack and Python assertions")
    if args.runtime_workers:
        os.environ["GOMAXPROCS"] = str(args.runtime_workers)
    if args.tsid_mib < 0:
        p.error("TSID cache cannot be negative")
    if args.workers < 2 or args.workers % 2 or args.offered % (2*BATCH) or not RATE <= args.offered <= ACTIVE:
        p.error("use an even worker count and a multiple of two batches between 1M/s and 10M/s")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    volume = args.report.parent.resolve()
    if mount(volume).split()[1] in ("tmpfs", "ramfs"):
        p.error("require a persistent test volume")
    report = dict(passed=False, sender_sha256=digest(args.sender), host=platform.platform(),
                  filesystem=mount(volume).split()[1], cpus=os.cpu_count(), process_cpus=len(os.sched_getaffinity(0)),
                  scope="one guest, shared volume, VM local storage, historical last_over_time",
                  resource_limits=resource_limits(),
                  copies=3, write_mode="asynchronous", configured_flush_interval_s=1, split_history=args.split_history,
                  stores=3, inserts=2, selects=2, tenants=list(TENANTS), active_series=ACTIVE,
                  offered=args.offered, duration=DURATION, cold_pools=args.cold_pools, cold_period=args.cold_period,
                  workers=args.workers, batch=BATCH, panels=PANELS, warm=WARM)
    if args.runtime_workers:
        report["runtime_workers"] = args.runtime_workers
    try:
        with tempfile.TemporaryDirectory(prefix="zm-vm-", dir=volume) as root:
            c = Reference(args, Path(root))
            try:
                benchmark(c, args, report)
            finally:
                c.close()
                with args.report.with_suffix(".nodes.log").open("w") as out:
                    for path in sorted(c.root.glob("*.log")):
                        for line in path.read_text(errors="replace").splitlines():
                            if "warn" in line.lower() or "error" in line.lower():
                                print(path.stem, line[:512], file=out)
    except BaseException as e:
        report["failure"] = str(e)[:2048]
        update(args, report, "failed during "+report.get("stage", "startup"))
        raise
    if not report["passed"]:
        raise SystemExit("incomplete workload, see report")


if __name__ == "__main__":
    main()
