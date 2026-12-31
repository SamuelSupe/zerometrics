"""Every node misses a different part of a window, including before raw expiry."""
import argparse
import json
from pathlib import Path
import time
import tempfile

from cluster import eventually, get, http, query, series, write
from shared_nothing import cluster, isolated, pause, repair, value, clean
import otlp


def check(binary, root):
    policy=dict(backfill_window="6s",raw_retention="8s",tiers=[
        dict(name="short",interval="2s",retention="2m",rules=[
            dict(metric="rooms",kind="gauge",group_by=["site"],stats=["sum","count","first","last"]),
            dict(metric="watts",kind="gauge",stats=["sum","count"]),
            dict(metric="steps_total",kind="counter",group_by=[],stats=["resets","increase"])])])
    with cluster(binary,root,"rollup-conflict",policy=policy) as c:
        c.launch()
        w,q=c.urls[c.inserts[0]],c.urls[c.selects[0]]
        end=int(time.time()//2)*2000
        def increment(start, at, n):
            msg=otlp.delta(at*10**6,n)
            msg.resource_metrics[0].scope_metrics[0].metrics[0].sum.data_points[0].start_time_unix_nano=start*10**6
            assert otlp.push(w,msg)==0
        for i,node in enumerate(c.stores):
            stamp=end-1900+i*700
            data=b"".join(series({"__name__":name,"site":"north","instance":"1"},[(stamp,n)])
                         for name,n in [("rooms",1<<i),("watts",1<<i),("steps_total",[10,2,7][i])])
            with isolated(c,c.inserts[0],node):
                assert write(w,data)[0]==204
                increment(stamp-700,stamp,1<<i)
        assert value(q,"sum_over_time(rooms[2s])",end)=="7"
        assert value(q,"zm_delta_total",end)=="7"
        eventually(lambda: not query(q, "rooms[2s]", end/1000), timeout=13)
        def reject_ambiguous(name):
            code,_,body=http(q+"/api/v1/query?query="+name+"&time="+str(end/1000))
            assert code==503,(code,body[:160])
        reject_ambiguous("rooms:zm:short:sum")
        reject_ambiguous("watts:zm:short:sum")
        eventually(lambda:all(c.status(n)["slots"]["0"]["retention_waiting"] for n in c.stores))
        report=repair(c)
        assert report["divergent"]==1 and report["repaired"]==3,report
        def verify():
            assert not query(q,"rooms[2s]",end/1000)
            for expr,n in [("rooms:zm:short:sum",7),("rooms:zm:short:count",3),
                           ("rooms:zm:short:first",1),("rooms:zm:short:last",4),
                           ("watts:zm:short:sum",7),("watts:zm:short:count",3),
                           ("steps_total:zm:short:resets",1),("steps_total:zm:short:increase",7)]:
                assert value(q,expr,end)==str(n),expr
        verify()
        # A subsequent verified cut can now release physical retention.
        eventually(lambda:time.time()*1000>end+15500,timeout=12)
        repair(c)
        def expired():
            data=get(q,"status/usage")["shards"][0]["replicas"]
            return len(data)==3 and all(r["rawBlockSamples"]==r["headSamples"]==0 for r in data)
        eventually(expired,8)
        verify()
        latest=int(time.time()*1000)-10
        increment(end-500,latest,8)
        assert value(q,"zm_delta_total",latest)=="15"
        c.admin("checkpoint")
        for n in c.stores:
            c.stop(n,kill=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        verify()
        assert value(q,"zm_delta_total",latest)=="15"
        clean(c)
        print("three complementary losses, grouped and plain rollups, counter reset, physical expiry and recovery passed")


def preserve_sealed(binary, root):
    # A divergent suffix must not change the digest of a previously
    # sealed, non-empty prefix, even when its public raw rows have expired.
    policy = dict(backfill_window="20s", raw_retention="22s", tiers=[
        dict(name="short", interval="2s", retention="2m", rules=[
            dict(metric="rooms", kind="gauge", group_by=[], stats=["sum", "count"])])])
    with cluster(binary, root, "sealed-prefix", policy=policy) as c:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        end = (int(time.time() // 2) - 7) * 2000
        initial = b"".join(series({"__name__": "rooms", "id": str(n)}, [(end-1500, n)])
                           for n in (3, 1, 2))
        assert write(w, initial)[0] == 204
        eventually(lambda: not query(q, "rooms[2s]", end / 1000), timeout=14)
        assert value(q, "rooms:zm:short:sum", end) == "6"
        now = int(time.time() * 1000)
        with isolated(c, c.inserts[0], c.stores[0]):
            assert write(w, series({"__name__": "rooms", "id": "5"}, [(now, 5)]))[0] == 204
        report = repair(c)
        assert report["divergent"] == 1 and report["repaired"] >= 1, report
        # Background rollups can independently seal new empty windows
        # across a segment gap after the repair releases its verified cut.
        eventually(lambda: c.admin("repair", "--verify-only", check=False).returncode == 0, 8)
        c.admin("checkpoint")
        for n in c.stores:
            c.stop(n, kill=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        assert value(q, "rooms:zm:short:sum", end) == "6"
        assert value(q, "rooms:zm:short:count", end) == "3"
        assert value(q, 'rooms{id="5"}', now) == "5"
        print("sealed, non-empty prefix survived divergent suffix repair, verified readback and restart")


def staggered_expiry(binary, root):
    # A crash before a retention commit leaves one shorter cumulative
    # boundary alongside two longer ones, all with the same stream start.
    policy = dict(backfill_window="8s", raw_retention="16s")
    archive = root / "before-repair"

    def send(w, start, at, n):
        for encode in (otlp.delta, otlp.exponential):
            msg = encode(at * 10**6 + 87, n)
            metric = msg.resource_metrics[0].scope_metrics[0].metrics[0]
            point = getattr(metric, metric.WhichOneof("data")).data_points[0]
            point.start_time_unix_nano = start * 10**6 + 87
            assert otlp.push(w, msg) == 0

    def totals(q, t):
        return [value(q, expr, t) for expr in (
            "zm_delta_total", "histogram_count(zm_latency)", "histogram_sum(zm_latency)")]

    with cluster(binary, root, "staggered", policy=policy) as c:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]

        def physical():
            rows = get(q, "status/usage")["shards"][0]["replicas"]
            return sorted(r["rawBlockSamples"] + r["headSamples"] for r in rows)

        second = int(time.time() * 1000) - 50
        first = second - 5200
        send(w, first - 3000, first, 1)
        send(w, first, second, 2)
        c.admin("checkpoint")
        eventually(lambda: time.time() * 1000 > first + 16300, 18)
        repair(c)
        eventually(lambda: physical() == [2, 2, 2], 6)
        assert totals(q, second) == ["3", "3", "4.5"]
        eventually(lambda: time.time() * 1000 > second + 16300, 9)
        slow = c.nodes[1]
        gate, marker = pause(c, slow, "WAL_SYNC")
        try:
            repair(c)
            eventually(marker.exists, 5)
            c.stop(slow, kill=True)
        finally:
            gate.unlink(missing_ok=True)
        c.start(slow)
        c.wait()
        eventually(lambda: physical() == [0, 0, 2], 6)
        third = int(time.time() * 1000) - 50
        send(w, second, third, 4)
        assert totals(q, third) == ["7", "7", "10.5"]
        result = c.admin("backup", "--archive", archive)
        digest = json.loads(result.stdout)["sha256"]
        assert repair(c)["divergent"] == 1
        assert totals(q, third) == ["7", "7", "10.5"]
        clean(c)

    with cluster(binary, root, "recovered", cluster_id="new-cluster", policy=policy) as c:
        c.cfg["restore_from"] = digest
        c.config()
        for node in c.nodes:
            c.admin("restore", "--to", node, "--archive", archive, "--digest", digest)
        c.launch(restored=True)
        fourth = int(time.time() * 1000)
        send(c.urls[c.inserts[1]], third, fourth, 8)
        assert totals(c.urls[c.selects[1]], fourth) == ["15", "15", "22.5"]
        print("unequal Delta prefixes survived repair, distributed backup and continuation after restore")


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    args=ap.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.binary,Path(tmp))
        preserve_sealed(args.binary, Path(tmp))
        staggered_expiry(args.binary,Path(tmp))
