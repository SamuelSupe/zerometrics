"""Signed local deployments, live RF3 membership changes and restart fences."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from cluster import Cluster, eventually, http, query, series, write
import tenancy


def read(c, ts, n, points):
    for selector in c.selects:
        q = c.urls[selector]
        result = query(q, "sum(count_over_time(moved_total[5m]))", ts / 1000)
        assert result[0]["value"][1] == str(n * points), result
        assert len(query(q, "moved_total", ts / 1000)) == n


def push(c, ts, n, value):
    payload = b"".join(series({"__name__": "moved_total", "key": str(i)}, [(ts, i + value)])
                       for i in range(n))
    for insert in c.inserts:
        result = write(c.urls[insert], payload)
        assert result[0] == 204, result
        c.wait_ingress(insert)


def verify(c, generation):
    eventually(lambda: all(c.status(g)["generation"] == generation and c.status(g)["complete"]
                           for g in c.inserts + c.selects))
    r = json.loads(c.admin("preflight").stdout)
    assert r["ready"] and r["generation"] == generation, r
    return r


def scaling(binary, root, mode="quorum"):
    with Cluster(binary, root, clients=2, shards=8, slots=8, extra=1, mode=mode,
                 cluster_id="membership-" + mode) as c:
        c.launch()
        n, ts = 83, int(time.time() - 60) * 1000
        verify(c, 1)
        push(c, ts, n, 1)
        # Removing or adding an active owner directly must fail at signing.
        c.cfg["storage"][-1]["standby"] = False
        assert c.sign(root / "unsafe.yaml", c.path, check=False).returncode != 0
        c.cfg["previous"] = {name: 100 for name in c.stores}
        proposal = c.candidate("expand")
        plan = json.loads(c.admin("plan", "--next-config", proposal).stdout)
        assert plan["dual_write"] and plan["moved_slots"] > 0, plan
        c.publish(proposal)
        d = verify(c, 2)
        assert d["route"]["pending"]
        read(c, ts, n, 1)
        push(c, ts + 1000, n, 2)
        read(c, ts + 1000, n, 2)
        repair = subprocess.run(c.command("repair-0", "--once", "--jobs", "2",
                                "--progress", str(root / "cursor.json")), capture_output=True, text=True)
        assert repair.returncode == 0, (repair.stdout, repair.stderr)
        assert json.loads(repair.stdout)["verified"] == 8
        print("dual routing, historical reads and independent parallel repair passed")
        del c.cfg["previous"]
        c.publish(c.candidate("cutover"))
        d = verify(c, 3)
        assert not d["route"]["pending"] and d["coverage_digest"]
        read(c, ts + 1000, n, 2)
        push(c, ts + 2000, n, 3)
        c.cfg["previous"] = {name: 100 for name in c.nodes}
        c.cfg["storage"][-1]["standby"] = True
        c.publish(c.candidate("drain"))
        verify(c, 4)
        push(c, ts + 3000, n, 4)
        del c.cfg["previous"]
        c.publish(c.candidate("shrink"))
        d = verify(c, 5)
        assert not d["route"]["pending"] and d["coverage_digest"]
        read(c, ts + 3000, n, 4)
        c.wait_journals()
        for node in c.nodes:
            c.stop(node, kill=True)
        for node in c.nodes:
            c.start(node)
        c.wait()
        read(c, ts + 3000, n, 4)
        print(mode, "verified expand, shrink, durable cutover evidence, restart and exact dedup passed")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--work-dir", type=Path)
    ap.add_argument("--mode", default="quorum")
    a = ap.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        scaling(a.binary, a.work_dir or Path(tmp), a.mode)


if __name__ == "__main__":
    main()
