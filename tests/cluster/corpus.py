"""Compare one upstream load with standalone, distributed raw, pushed and Rust paths."""
import argparse
import collections
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import cluster
import tenancy
from cluster import Cluster, ROOT
from e2e import loopback_addrs, process, wait_ready
sys.path.insert(0, str(ROOT / "tests/compat"))
from compare import equal, groups, query, write
from matrix import cases, sliding

HANDOFF = os.getenv("ZM_COMPAT_HANDOFF") == "1"


def execute(binary, commands, group, path, report, counts, copies):
    with contextlib.ExitStack() as stack:
        (path/"prom.yml").write_text("global:\n  evaluation_interval: 1m\nstorage:\n  tsdb:\n    out_of_order_time_window: 100y\n")
        ref, local, grpc = loopback_addrs(3, stack=stack, candidates=cluster.PORTS)
        prom = stack.enter_context(process(
            ["prometheus", "--config.file="+str(path/"prom.yml"), "--web.listen-address="+ref,
             "--web.enable-remote-write-receiver", "--storage.tsdb.path="+str(path/"prom"),
             "--storage.tsdb.retention.time=100y", "--log.level=error"], path/"reference.log"))
        zm = stack.enter_context(process(
            [binary, "--http-addr", local, "--grpc-addr", grpc, "--data-dir", str(path/"db"),
             "--config", tenancy.local(path, tenants=[dict(id="101", name="corpus", policy=dict(backfill_window="100y"))]), "--no-query-cache"], path/"local.log"))
        writers = ["http://"+ref, "http://"+local]
        readers = list(writers)
        instances = []
        for mode in ["native", "rust"]:
            inst = stack.enter_context(Cluster(binary, path/mode, copies=copies, extra=int(HANDOFF), clients=2, shards=4,
                                               policy={"backfill_window":"100y"}, cluster_id=f"{mode}-{os.getpid()}",
                                               mode=os.getenv("ZM_COMPAT_WRITE_MODE", "quorum")))
            if HANDOFF:
                inst.configure_offline_owner()
            instances.append(inst)
            flags = ["--no-zerolang"] if mode == "rust" else []
            for name in inst.stores:
                inst.start(name, "--bootstrap", *flags)
            inst.start(inst.inserts[0], *flags)
            inst.start(inst.selects[0], *flags)
            writers.append(inst.urls[inst.inserts[0]])
            readers.append(inst.urls[inst.selects[0]])
            if mode == "native":
                inst.start(inst.selects[1], "--no-batch-queries")
                readers.append(inst.urls[inst.selects[1]])
        wait_ready(prom, writers[0])
        wait_ready(zm, writers[1])
        for inst in instances:
            inst.wait()
        for c in commands:
            if "block" in c:
                with tenancy.issuer(None):
                    results = [write(u, c) for u in writers[:2]]
                results.extend(write(u, c) for u in writers[2:])
                assert all(s//100 == 2 and n == c["count"] for s, n, _ in results), (group, c["count"], results)
                for inst in instances:
                    inst.wait_ingress(inst.inserts[0])
                counts["writes"] += c["count"]
                continue
            with tenancy.issuer(None):
                actual = [query(u, c) for u in readers[:2]]
            actual.extend(query(u, c) for u in readers[2:])
            ref, standalone, pushed, raw, rust = actual
            result = {"group":group, "expr":c["expr"], "range":c["range"], "status":ref[0]}
            if ("success" in c and (ref[0] == 200) != c["success"]) or not equal(ref, standalone) or not (
                    pushed == raw == rust == standalone):
                category = "mismatch"
                result.update(case=c, prometheus=ref, standalone=standalone, pushed=pushed, raw=raw, rust=rust)
            else:
                category = "match" if ref[0] == 200 else "matching_error"
            counts[category] += 1
            print(json.dumps(dict(result, category=category), ensure_ascii=False), file=report, flush=True)
        for inst in instances:
            counts["buffered_requests"] += inst.wait_ingress(inst.inserts[0])
            if HANDOFF:
                counts["handoffs"] += inst.committed_handoffs()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--binary", required=True)
    p.add_argument("--corpus", type=Path)
    p.add_argument("--features", type=Path)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--copies", type=int, default=3)
    p.add_argument("--only", help="comma separated group ids")
    p.add_argument("--part", default="0/1", help="zero based part/total")
    a = p.parse_args()
    if "orbstack" not in os.uname().release.lower():
        sys.exit("run in OrbStack")
    if "version 3.17.0 " not in subprocess.check_output(["prometheus","--version"], text=True):
        sys.exit("require Prometheus 3.17.0")
    os.environ.update(GOMAXPROCS="2", TOKIO_WORKER_THREADS="2")
    part, total = map(int, a.part.split("/"))
    cluster.PORTS = cluster.PORTS[part::total]
    only = set(map(int, a.only.split(","))) if a.only else None
    counts = collections.Counter()
    with a.report.open("w") as report:
        def run(i, commands):
            with tempfile.TemporaryDirectory(prefix="zm-cluster-diff-") as tmp:
                execute(a.binary, commands, i, Path(tmp), report, counts, a.copies)
        if a.corpus:
            for i, (name, commands) in enumerate(groups(a.corpus)):
                if i % total != part or (only is not None and i not in only):
                    continue
                run(i, commands)
                if i//total % 10 == 0:
                    print(i, name, dict(counts), flush=True)
        if a.features and part == 0:
            run(-1, cases(json.loads(a.features.read_text())))
            run(-2, sliding())
    print(dict(counts))
    if (os.getenv("ZM_COMPAT_WRITE_MODE") == "async" and a.corpus and not only
            and total in (1, 3) and not counts["buffered_requests"]):
        sys.exit("async corpus did not reach buffered admission")
    if HANDOFF and a.corpus and not only and not counts["handoffs"]:
        sys.exit("degraded corpus never committed on a replacement")
    if not counts["match"] or counts["mismatch"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
