"""Real process tests for independent journals, quorum coverage and repair.

Requires the fault-injection feature. No load generator, no remote services.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import random
from pathlib import Path
import struct
import subprocess
import tempfile
import time

from cluster import Cluster, eventually, get, http, query, series, write
from e2e import field, sample
import otlp
import multi


def cluster(binary, root, name, **options):
    options.setdefault("cluster_id", "replication-"+name)
    return Cluster(binary, root / name, shards=1, slots=1, resources={"request_timeout_ms": 2600},
                   **options)


def metric(t, value, name="sync_total"):
    return series({"__name__": name}, [(t, value)])


@contextlib.contextmanager
def isolated(c, client, *nodes):
    root = c.root / "links"
    root.mkdir(exist_ok=True)
    files = [root / f"{client}--{node}" for node in nodes]
    for f in files:
        f.touch()
    try:
        yield
    finally:
        for f in files:
            f.unlink(missing_ok=True)


def pause(c, node, stage):
    gate = c.root / node / ("PAUSE_BEFORE_" + stage)
    marker = c.root / node / ("WAITING_FOR_" + stage)
    marker.unlink(missing_ok=True)
    gate.touch()
    return gate, marker


def value(q, expr, t):
    return query(q, expr, t/1000)[0]["value"][1]


def repair(c):
    return json.loads(c.admin("repair").stdout)


def clean(c):
    report = repair(c)
    assert report["repaired"] == report["damaged"] == report["divergent"] == report["missing"] == 0, report


def counters(url, *names):
    code, _, text = http(url+"/metrics")
    assert code == 200
    metrics = dict(line.split() for line in text.splitlines()
                   if line.startswith(b"zerometrics_") and b"{" not in line)
    return tuple(int(metrics[b"zerometrics_"+name.encode()]) for name in names)


def inventory_bytes(c):
    return {node: counters(c.urls[node],"repair_inventory_bytes_total","repair_staged_bytes_total")
            for node in c.stores}


def modes(binary, root):
    for mode, need in [("fast",1), ("quorum",2), ("all",3)]:
        with cluster(binary, root, mode, mode=mode) as c, ThreadPoolExecutor() as executor:
            c.launch()
            policy = c.status(c.inserts[0])["persistence"]
            assert policy["acknowledgement"] == "synchronous" and policy["wal"] == "sync"
            assert policy["sync_copies_at_ack"] == policy["required_copies"] == need
            t = int(time.time()-10)*1000
            w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
            # Block every disk before commit. The first successful return must
            # correspond to precisely W distinct volumes crossing this fence.
            gates = [pause(c, name, "WAL_SYNC") for name in c.nodes]
            future = executor.submit(write, w, metric(t, 8))
            try:
                eventually(lambda: all(marker.exists() for _,marker in gates), 2)
                # A concurrent query must finish against the published
                # prefix even while every copy is blocked before fsync.
                assert value(q, "absent(sync_total)", t) == "1"
                assert not future.done()
                for i in range(need):
                    time.sleep(.055)
                    assert not future.done(), mode
                    gates[i][0].unlink()
                res = future.result(timeout=1.5)
                assert res[0] == 204, (mode, res)
            finally:
                for gate,_ in gates:
                    gate.unlink(missing_ok=True)
            c.admin("checkpoint")
            assert value(q,"sum(sync_total)",t) == "8"
            # Delayed third copies finish even if the client got a quorum.
            clean(c)
            with isolated(c,c.selects[0],*c.nodes[:need-1]):
                assert value(q,"sync_total",t) == "8"
            with isolated(c,c.selects[0],*c.nodes[:need]):
                for uri in ("query?query=absent(sync_total)", "labels", "series?match[]=sync_total"):
                    res = http(q+"/api/v1/"+uri)
                    assert res[0] == 503, (mode, uri, res)
            with isolated(c,c.inserts[0],*c.nodes[need-1:]):
                res = write(w,metric(t+1000,9))
                assert res[0]==503, (mode,res)
                eventually(lambda: c.status(c.inserts[0])["unavailable"] == [0], 5)
            with isolated(c,c.inserts[0],*c.nodes[need:]):
                assert write(w,metric(t+1000,9))[0]==204
                eventually(lambda: c.status(c.inserts[0])["complete"], 5)
            assert value(q,"sync_total",t+1000) == "9"
            print(mode, "sync gate, missing writers, strict read coverage and exact retries passed")


def asynchronous(binary, root):
    with cluster(binary, root, "async", mode="async") as c, ThreadPoolExecutor() as executor:
        c.cfg["resources"]["request_timeout_ms"] = 6000
        c.cfg["tenants"][0]["quotas"] = dict(queued_bytes=1<<20)
        c.cfg["policy"]["wal"] = "sync"
        assert c.config(check=False).returncode
        del c.cfg["policy"]["wal"]
        c.config()
        assert subprocess.run(c.command(c.stores[0], "--check-config", "--wal", "sync"),
                              capture_output=True).returncode
        c.launch()
        t = int(time.time()-10)*1000
        name, q = c.inserts[0], c.urls[c.selects[0]]
        w = c.urls[name]
        status = c.status(name)
        assert status["write_mode"]=="async"
        policy = status["persistence"]
        assert policy["acknowledgement"] == "buffered" and policy["wal"] == "async"
        assert policy["sync_copies_at_ack"] == 0 and policy["required_copies"] == 3
        assert json.loads(c.admin("preflight").stdout)["persistence"] == policy
        def pending():
            return counters(w,"async_accepted_samples_total","async_pending_samples",
                            "async_applied_samples_total","async_failed_samples_total")
        def flushed():
            return all(counters(c.urls[n],"storage_wal_buffered_entries_total",
                                "storage_wal_pending_entries","storage_wal_flushed_entries_total")
                       == (1,0,1) for n in c.stores)
        # Fence both the pre-application and pre-durable stages. A successful
        # client response must cross neither, yet keep its quota reservation.
        buffers = [pause(c, n, "WAL_BUFFER") for n in c.stores]
        flushes = [pause(c, n, "ASYNC_FLUSH") for n in c.stores]
        try:
            symbols = b"".join(field(4,s) for s in ("","__name__","sync_total","request count"))
            row = field(1,b"\x01\x02") + field(2,sample(t,17)) + field(5,b"\x08\x01\x18\x03")
            code, headers, _ = write(w, symbols + field(5,row), 2)
            assert code == 204 and headers["X-Prometheus-Remote-Write-Samples-Written"] == "1"
            eventually(lambda: all(m.exists() for _,m in buffers), 2)
            assert pending()==(1,1,0,0),pending()
            assert get(q, "metadata")["sync_total"][0]["help"] == "request count"
            assert counters(w,"write_queue_bytes")[0]>0
            assert value(q,"absent(sync_total)",t)=="1"
            # Span a full health-poll interval plus its RPC timeout. The
            # previous applied prefix remains available behind this barrier.
            through = time.monotonic() + 2.2
            while time.monotonic() < through:
                time.sleep(.1)
                assert c.complete(), "a busy WAL was mistaken for a missing replica"
            # Usage takes an administrative read fence behind the stopped
            # WAL. The ingress byte gauge is available without that fence.
            exited=executor.submit(c.stop,name)
            time.sleep(.08)
            assert not exited.done()
            for gate,_ in buffers:
                gate.unlink()
            assert exited.result(timeout=4)==0
            eventually(lambda: all(m.exists() for _,m in flushes),4)
            # An idle flush can stall after publication. A reader should see
            # that applied prefix without waiting for fsync or changing it.
            assert value(q, "sync_total", t) == "17"
            for n in c.stores:
                assert counters(c.urls[n],"storage_wal_pending_entries","storage_wal_flushed_entries_total")== (1,0)
        finally:
            for gate,_ in buffers+flushes:
                gate.unlink(missing_ok=True)
        eventually(flushed,4)
        # No checkpoint or clean close can provide accidental durability.
        for n in c.stores:
            c.stop(n,kill=True)
        for n in c.stores+[name]:
            c.start(n)
        c.wait()
        assert get(q,"status/usage")["ledger"]["reservedBytes"]==0
        for n in c.stores:
            with isolated(c,c.selects[0],*(s for s in c.stores if s!=n)):
                assert value(q,"sync_total",t)=="17"
        with isolated(c,name,c.stores[-1]):
            eventually(lambda: not c.status(name)["complete"],5)
            assert write(w,metric(t+1000,19))[0]==503
            assert pending()==(0,0,0,0)
        eventually(c.complete,5)
        assert write(w,metric(t+1000,19))[0]==204
        eventually(lambda: pending()==(1,0,1,0))
        eventually(flushed,5)
        assert value(q,"sum_over_time(sync_total[5s])",t+1000)=="36"
        clean(c)
        # A successful receipt is not a durable send log. Lose the accepting
        # process and all three uncommitted copies, then retry from the client.
        buffers = [pause(c, n, "WAL_BUFFER") for n in c.stores]
        try:
            assert write(w, metric(t+2000, 23))[0] == 204
            eventually(lambda: all(m.exists() for _, m in buffers), 3)
            assert pending() == (2, 1, 1, 0)
            for n in [name] + c.stores:
                c.stop(n, kill=True)
        finally:
            for gate, _ in buffers:
                gate.unlink(missing_ok=True)
        for n in c.stores + [name]:
            c.start(n)
        c.wait()
        assert pending() == (0, 0, 0, 0)
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s != n)):
                assert value(q, "sum_over_time(sync_total[5s])", t+2000) == "36"
        assert write(w, metric(t+2000, 23))[0] == 204
        eventually(lambda: pending() == (1, 0, 1, 0))
        eventually(flushed, 5)
        assert value(q, "sum_over_time(sync_total[5s])", t+2000) == "59"
        clean(c)
        print("async ACK lost before any commit, flushed prefix intact on every owner, client retry passed")
        # The only copy of the asynchronous submission is at this ingress.
        # Restart its final destination and verify direct retry.
        victim = c.stores[-1]
        gate, marker = pause(c, victim, "WAL_BUFFER")
        try:
            assert write(w, metric(t+3000, 29))[0] == 204
            eventually(marker.exists, 3)
            with isolated(c, name, victim):
                c.stop(victim, kill=True)
                gate.unlink()
                c.start(victim)
                time.sleep(.3)
        finally:
            gate.unlink(missing_ok=True)
        c.wait()
        eventually(lambda: pending()[1] == 0, 8)
        assert pending() == (2, 0, 2, 0), pending()
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s != n)):
                assert value(q, "sum_over_time(sync_total[5s])", t+3000) == "88"
        clean(c)
        print("async storage retry across a storage restart retained one copy per owner")
        print("async ingress, quota lifetime, SIGTERM drain, idle flush, RF3 replay and backpressure passed")


def async_burst(binary, root):
    # One HTTP request spans several WAL entries. Neither publication nor
    # kernel writeback is sufficient to move the flushed prefix forward.
    with cluster(binary, root, "async-burst", mode="async") as c:
        c.cfg["resources"]["request_timeout_ms"] = 10000
        c.cfg.update(grouped_log=True, indexed_log=True)
        c.config()
        c.launch()
        count = 96_000
        end = int(time.time()*1000)-3000
        rng = random.Random(506)
        data = series({"__name__": "burst_total"},
                      [(end-count+1+i, rng.random()) for i in range(count)])
        q = c.urls[c.selects[0]]
        expr = "count_over_time(burst_total[120s])"

        def journals():
            return [counters(c.urls[n], "storage_wal_pending_bytes",
                             "storage_wal_buffered_entries_total",
                             "storage_wal_flushed_entries_total") for n in c.stores]

        gates = [pause(c, n, "ASYNC_FLUSH") for n in c.stores]
        try:
            assert write(c.urls[c.inserts[0]], data)[0] == 204
            assert c.wait_ingress(c.inserts[0]) == 1
            eventually(lambda: all(marker.exists() for _, marker in gates), 10)
            pending = journals()
            assert all(size >= 512*1024 and entries > 1 and flushed == 0
                       for size, entries, flushed in pending), pending
            assert value(q, expr, end) == str(count)
        finally:
            for gate, _ in gates:
                gate.unlink(missing_ok=True)
        eventually(lambda: all(size == 0 and entries == flushed > 1
                               for size, entries, flushed in journals()), 10)
        for n in c.stores:
            c.stop(n, kill=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s != n)):
                assert value(q, expr, end) == str(count)
        print("async multi-entry write visible before flush and recovered independently on all three owners")


def async_recovery(binary, root):
    with cluster(binary, root, "async-recovery", mode="async") as c:
        c.cfg["tenants"][0]["quotas"] = dict(queued_bytes=1<<20)
        c.config()
        c.launch()
        t = int(time.time()-10)*1000
        w, retry = (c.urls[n] for n in c.inserts)
        q = c.urls[c.selects[0]]
        victim = c.stores[0]
        # Lose one destination after the gateway response. The other two
        # stores can apply the batch, but this is not a successful RF3 write.
        gate, marker = pause(c, victim, "WAL_BUFFER")
        try:
            assert write(w, metric(t, 11))[0] == 204
            eventually(marker.exists, 2)
            c.stop(victim, kill=True)
            eventually(lambda: counters(w, "async_failed_requests_total", "async_failed_samples_total",
                                         "async_pending_requests", "async_applied_samples_total",
                                         "write_queue_bytes") == (1,1,0,0,0), 6)
        finally:
            gate.unlink(missing_ok=True)
        c.start(victim)
        c.wait()
        eventually(lambda: get(q,"status/usage")["ledger"]["reservedBytes"] == 0)
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s!=n)):
                if n == victim:
                    assert value(q, "absent(sync_total)", t) == "1"
                else:
                    assert value(q, "sync_total", t) == "11"
        assert write(retry, metric(t, 11))[0] == 204
        assert c.wait_ingress(c.inserts[1]) == 1
        eventually(lambda: all(counters(c.urls[n], "storage_wal_pending_entries") == (0,) for n in c.stores))
        # Kill all nodes with the next sample applied but still unsynced.
        # A surviving suffix is allowed. The flushed prefix must survive
        # independently and a retry must never create a duplicate.
        gates = [pause(c, n, "ASYNC_FLUSH") for n in c.stores]
        try:
            assert write(retry, metric(t+1000, 13, "new_series"))[0] == 204
            assert c.wait_ingress(c.inserts[1]) == 2
            eventually(lambda: all(m.exists() for _,m in gates), 5)
            for n in c.stores:
                assert counters(c.urls[n], "storage_wal_pending_entries") == (1,)
                c.stop(n, kill=True)
        finally:
            for gate, _ in gates:
                gate.unlink(missing_ok=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s!=n)):
                assert value(q, "sync_total", t) == "11"
        assert write(retry, metric(t+1000, 13, "new_series"))[0] == 204
        assert c.wait_ingress(c.inserts[1]) == 3
        for n in c.stores:
            assert c.stop(n) == 0
        for n in c.stores:
            c.start(n)
        c.wait()
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s!=n)):
                assert value(q, "sum_over_time(new_series[5s])", t+1000) == "13"
                assert value(q, "sum_over_time(sync_total[5s])", t+1000) == "11"
        # The retry is a different request. The initially missing owner
        # assigned the series a different creation order. Repair must merge
        # that provenance even though all three sample values already match.
        report = repair(c)
        assert report["divergent"] == 1 and report["repaired"] > 0, report
        assert report["damaged"] == report["missing"] == 0, report
        clean(c)
        for n in c.stores:
            c.stop(n, kill=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        clean(c)
        for n in c.stores:
            with isolated(c, c.selects[0], *(s for s in c.stores if s!=n)):
                assert value(q, "sum_over_time(new_series[5s])", t+1000) == "13"
                assert value(q, "sum_over_time(sync_total[5s])", t+1000) == "11"
        print("async post-ACK failure, reservation release, pre-flush crash, retry, shutdown and repair passed")


def handoff(binary, root):
    for mode, need in [("fast", 1), ("quorum", 2), ("all", 3), ("async", 3)]:
        # Keep a configuration majority even when only one data owner
        # answers. Standbys can witness the generation, never a data vote.
        voters = max(4, 2*(4-need)+1)
        with cluster(binary, root, "handoff-" + mode, mode=mode, extra=voters-3) as c:
            c.launch()
            old, new = "store-0", "store-3"
            t = int(time.time()-75)*1000
            w = c.urls[c.inserts[0]]
            eventually(c.complete)
            assert write(w, metric(t, 3))[0] == 204
            c.wait_ingress(c.inserts[0])
            c.cfg["previous"] = {n:100 for n in c.stores}
            c.cfg["storage"][0]["standby"] = True
            c.cfg["storage"][3]["standby"] = False
            c.publish(c.candidate("dual"))
            ring = c.status()["route"]["ring"]

            def pending():
                route = json.loads(c.admin("status").stdout)["route"]
                assert route["ring"] == ring, route
                return bool(route["pending"])

            eventually(pending)
            # These nodes belong to both sets. Keep W-1 of them reachable.
            # Losing either exclusive owner leaves W replies in the union,
            # but only W-1 on one side of the handoff.
            blocked = ["store-1", "store-2"][need-1:]
            for i, absent in enumerate((new, old), 1):
                request = metric(t + 1000*i, 3+i)
                with isolated(c, c.inserts[0], absent, *blocked):
                    if mode == "async":
                        # The admission decision uses the latest health probe.
                        # Loss after admission is covered by async_recovery.
                        eventually(lambda: not c.status(c.inserts[0])["complete"])
                    reply = write(w, request)
                    assert reply[0] == 503, (mode, absent, reply)
                assert pending()
                with isolated(c, c.inserts[0], *blocked):
                    if mode == "async":
                        eventually(c.complete)
                    reply = write(w, request)
                    assert reply[0] == 204, (mode, reply)
                    c.wait_ingress(c.inserts[0])
            expr = "sum_over_time(sync_total[5m])"
            assert value(c.urls[c.selects[0]], expr, t+2000) == "12"
            del c.cfg["previous"]
            c.publish(c.candidate("switch"))
            route = json.loads(c.admin("preflight").stdout)["route"]
            assert not route["pending"] and route["ring"]["version"] == ring["version"] + 1, route
            assert c.status(new)["node"] in route["ring"]["ranges"][0]["owners"]
            c.admin("checkpoint")
            c.wait_journals()
            for n in c.nodes:
                c.stop(n, kill=True)
            for n in c.nodes:
                c.start(n)
            c.wait()
            clean(c)
            for n in c.selects:
                assert value(c.urls[n], expr, t+2000) == "12"
                assert value(c.urls[n], "count_over_time(sync_total[5m])", t+2000) == "3"
            print(mode, "both write sets required, exact replay and restart after cutover passed")


def independent(binary, root):
    with cluster(binary,root,"local") as c, ThreadPoolExecutor() as executor:
        c.launch()
        t = int(time.time()-90)*1000
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        a,b,d = c.nodes
        # With one node suspended after sync, W=2 must make progress.
        gate,marker = pause(c,a,"WAL_APPLY")
        task = executor.submit(write,w,metric(t,11))
        eventually(marker.exists, 2)
        assert task.result(timeout=2)[0]==204
        c.stop(a,kill=True)
        gate.unlink()
        c.start(a)
        c.ready(a)
        clean(c)
        # A checkpoint may be indefinitely slower than the live writer.
        gate,marker = pause(c,a,"DATA_IMAGE_0")
        task = executor.submit(c.admin,"checkpoint")
        try:
            eventually(marker.exists, 3)
            assert write(w,metric(t+1000,12))[0]==204
            assert value(q,"sync_total",t+1000)=="12"
        finally:
            gate.unlink(missing_ok=True)
        task.result()
        c.stop(a,kill=True)
        c.start(a)
        c.ready(a)
        clean(c)
        # Deliberately lose different updates on each recipient.
        for i,missing in enumerate(c.nodes):
            with isolated(c,c.inserts[0],missing):
                assert write(w, metric(t+2000+i*1000,13+i))[0]==204
        end = t+4000
        for missing in c.nodes:
            with isolated(c,c.selects[0],missing):
                assert value(q,"sum(count_over_time(sync_total[5s]))",end)=="5"
                assert value(q,"rate(sync_total[5s])",end)=="1"
                assert value(q,"increase(sync_total[5s])",end)=="5"
        # Rebuild each independent volume from the same fixed cut. Slow
        # image generation on one owner must not serialize the others.
        gates = [pause(c,n,"DATA_IMAGE_0") for n in c.nodes]
        job = executor.submit(repair,c)
        try:
            eventually(lambda: all(marker.exists() for _,marker in gates),10)
            assert value(q,"sum(count_over_time(sync_total[5s]))",end)=="5"
        finally:
            for gate,_ in gates:
                gate.unlink(missing_ok=True)
        report=job.result(timeout=20)
        assert report["divergent"]==1 and report["repaired"]==3,report
        print("three repair images prepared concurrently, live query preserved")
        clean(c)
        # The counter records attempts, including a failed dial. Check it
        # after a real checkpoint, restart, divergent queries and repair.
        calls={n: counters(c.urls[n],"rpc_calls_total")[0]
               for n in [*c.nodes,c.inserts[0],c.selects[0]]}
        assert all(calls[n]==0 for n in c.nodes),calls
        assert calls[c.inserts[0]]>0 and calls[c.selects[0]]>0,calls
        print("outbound cluster RPC calls",calls)
        c.stop(b,kill=True)
        assert write(w,metric(t+5000,16))[0]==204
        assert value(q,"sync_total",t+5000)=="16"
        c.start(b)
        c.ready(b)
        assert repair(c)["repaired"] >= 1
        clean(c)
        assert write(w,metric(t+6000,17))[0]==204
        assert value(q,"sync_total",t+6000)=="17"
        print("WAL suffix replay, checkpoint independence and exact quorum unions passed")


def divergent(binary,root):
    with cluster(binary,root,"divergent",mode="fast") as c:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        end = int(time.time()-1)*1000
        stale = struct.unpack("<d", struct.pack("<Q",0x7ff0000000000002))[0]
        for i, node in enumerate(c.nodes):
            with isolated(c,c.inserts[0],*(n for n in c.nodes if n!=node)):
                data = metric(end,[7,2,2][i],"majority") + metric(end,[2,7,3][i],"tie")
                data += metric(end,[4,stale,5][i],"tombstone")
                data += series({"__name__":"aligned"},[(end-1000+j, 700 if j%3==i else j) for j in range(700)])
                data += series({"__name__":"gaps_total"},[(end-1000+j,j) for j in range(700) if j%3!=i])
                data += series({"__name__":"conflict"},[(end-1000+j, [4,stale,5][i] if j==699 else j) for j in range(700)])
                assert write(w,data)[0]==204
                # Three disjoint Delta intervals arrive in reverse temporal order.
                at = (end-60_000*i)*1_000_000
                for message in (otlp.delta(at,i+1),otlp.exponential(at,i+1)):
                    assert otlp.push(w,message)==0
                    assert otlp.push(w,message)==0
        def check():
            assert value(q,"sum(majority)",end)=="2"
            for name in ("aligned","gaps_total"):
                assert value(q,f"sum_over_time({name}[2s])",end)==str(sum(range(700)))
                assert value(q,f"count_over_time({name}[2s])",end)=="700"
            assert query(q,"conflict",end/1000)==[]
            assert value(q,"tie",end)=="7"
            assert query(q,"tombstone",end/1000)==[]
            assert value(q,"zm_delta_total",end)=="6"
            assert value(q,"histogram_count(zm_latency)",end)=="6"
            assert value(q,"histogram_sum(zm_latency)",end)=="9"
        check()
        result=subprocess.run(c.command("repair-0","--once"),text=True,capture_output=True,timeout=30)
        assert result.returncode==0 and json.loads(result.stdout)["repaired"]==3,result
        check()
        clean(c)
        for node in c.nodes:
            c.stop(node,kill=True)
            c.start(node)
        c.wait()
        check()
        print("majority, deterministic tie, Stale NaN, raw Delta and native histogram repair passed")


def resume(binary,root):
    with cluster(binary,root,"resume") as c, ThreadPoolExecutor() as tasks:
        c.cfg["tenants"].append(dict(id="202", name="second"))
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t=int(time.time()-20)*1000
        rng=random.Random(138)
        # A single tenant piece spans more than one 1 MiB RPC frame.
        keys=[{"__name__":"portable","k":f"{i:03}"+rng.randbytes(20000).hex()} for i in range(32)]
        data=b"".join(series(key,[(t,i)]) for i,key in enumerate(keys))
        dest=c.nodes[-1]
        with isolated(c,c.inserts[0],dest):
            assert write(w,data)[0]==204
        gate,marker=pause(c,dest,"REPAIR_ACK")
        try:
            job=tasks.submit(c.admin,"repair",check=False)
            eventually(marker.exists,10)
            assert int(marker.read_text())==1<<20
            c.stop(dest,kill=True)
            assert job.result(timeout=10).returncode!=0
        finally:
            gate.unlink(missing_ok=True)
        # A superseded digest from an older interrupted cut may not
        # accumulate on the same slot, or erase the current resume point.
        prefix, = (c.root/dest/"repair").glob("incoming-*")
        orphan = prefix.with_name(prefix.name.rsplit("-",1)[0]+"-"+"0"*64)
        orphan.write_bytes(b"unused")
        c.start(dest)
        c.ready(dest)
        result=repair(c)
        assert result["resumed"]==1<<20 and result["repaired"]==1,result
        before=inventory_bytes(c)
        assert sum(staged for _,staged in before.values()) >= result["downloaded"] > 1<<20, before
        clean(c)
        after=inventory_bytes(c)
        for node,(checked,staged) in before.items():
            assert after[node][0] > checked + (1<<20) and after[node][1] == staged, (before,after)
        print("unchanged inventory bytes", sum(after[n][0]-before[n][0] for n in after), "staged bytes 0")
        assert value(q,"sum(portable)",t)==str(sum(range(32)))
        assert not list((c.root/dest/"repair").glob("incoming-*"))
        print("verified multi-frame resume after destination SIGKILL, repeated repair is clean")

        # Append to the last series only. The first complete MiB is
        # unchanged. Each candidate and the output still need a full hash.
        with isolated(c,c.inserts[0],dest):
            assert write(w,series(keys[-1],[(t+500,91)]))[0]==204
        gate,marker=pause(c,dest,"REPAIR_ACK")
        try:
            job=tasks.submit(c.admin,"repair",check=False)
            eventually(marker.exists,10)
            assert int(marker.read_text())==1<<20
            c.stop(dest,kill=True)
            assert job.result(timeout=10).returncode!=0
        finally:
            gate.unlink(missing_ok=True)
        # A synced reused block can itself be damaged between attempts.
        # The complete digest must reject the prefix, then allow a fresh repair.
        prefix, = (c.root/dest/"repair").glob("incoming-*")
        with prefix.open("r+b") as f:
            prior=f.read(1)
            f.seek(0)
            f.write(bytes([prior[0]^1]))
        c.start(dest)
        c.ready(dest)
        failed=c.admin("repair",check=False)
        assert failed.returncode!=0, failed.stdout
        assert prefix.stat().st_size > 1<<20  # the final frame reached full verification
        assert value(q,"sum(portable)",t+500)==str(sum(range(31))+91)
        report=repair(c)
        print("damaged prefix rejected, tail repair",report)
        assert report["divergent"]==1 and report["repaired"]==1, report
        assert report["downloaded"] < 2<<20 and 0 < report["uploaded"] < 1<<20, report
        assert report["download_reused"]==report["upload_reused"]==1<<20, report
        clean(c)
        assert value(q,"sum(portable)",t+500)==str(sum(range(31))+91)

        # A new gap in another tenant on the same slot must not pull
        # tenant 101 back across the network. Keep its post-cut WAL too.
        with isolated(c,c.inserts[0],dest):
            assert multi.write(w, "202", [(t, 34)])[0] == 204
        gate,marker=pause(c,dest,"REPAIR_ACK")
        try:
            job=tasks.submit(repair,c)
            eventually(marker.exists,10)
            assert write(w,metric(t+1000,77))[0]==204
        finally:
            gate.unlink(missing_ok=True)
        delta=job.result(timeout=15)
        assert delta["repaired"]==1 and 0 < delta["uploaded"]==delta["downloaded"] < 65536,delta
        assert delta["reused"] > 1<<20, delta
        clean(c)
        c.stop(dest,kill=True)
        c.start(dest)
        c.ready(dest)
        clean(c)
        assert value(q,"sum(portable)",t)==str(sum(range(32)))
        assert value(q,"sync_total",t+1000)=="77"
        assert multi.values(q,"202","same",time=t/1000)[0]["value"][1]=="34"
        print("one-tenant repair transferred",delta["downloaded"],"bytes, unchanged tenant and suffix survived")


def interrupted(binary,root):
    with cluster(binary,root,"interrupted") as c, ThreadPoolExecutor() as tasks:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t=int(time.time()-20)*1000
        dest=c.nodes[-1]
        with isolated(c,c.inserts[0],dest):
            assert write(w,metric(t,42))[0]==204
        gate,marker=pause(c,dest,"REPAIR_ACK")
        try:
            job=tasks.submit(c.admin,"repair","--admin-timeout","1500ms",check=False)
            eventually(marker.exists,5)
            assert job.result(timeout=6).returncode!=0
            # The destination is required for quorum. A frame still inside
            # sync/ack after the admin deadline must not block its writer.
            with isolated(c,c.inserts[0],c.nodes[0]):
                response=write(w,metric(t+1000,43))
                assert response[0]==204,response
            assert gate.exists()
        finally:
            gate.unlink(missing_ok=True)
        eventually(lambda: c.admin("repair",check=False).returncode==0,10)
        clean(c)
        assert value(q,"sum_over_time(sync_total[3s])",t+1000)=="85"
        assert not list((c.root/dest/"repair").glob("incoming-*"))
        print("timed-out upload never stalls the required writer, next cut repairs both values")


def damaged(binary,root):
    with cluster(binary,root,"corrupt") as c:
        c.launch()
        q,w=c.urls[c.selects[0]],c.urls[c.inserts[0]]
        t=int(time.time()-10)*1000
        assert write(w,metric(t,81))[0]==204
        c.admin("checkpoint")
        n=c.nodes[-1]
        c.stop(n,kill=True)
        for snap in (c.root/n/"snapshots").iterdir():
            if snap.is_file():
                with snap.open("r+b") as fp:
                    fp.seek(-1,2)
                    v=fp.read(1)
                    fp.seek(-1,2)
                    fp.write(bytes([v[0]^1]))
        c.start(n)
        # No local tenant authority survives a fully quarantined volume.
        # Use the independent administrator certificate to inspect recovery.
        eventually(lambda: any(m["slots"]["0"]["damaged"] for m in
                               json.loads(c.admin("status").stdout)["members"].values()))
        assert http(c.urls[n]+"/-/ready")[0]!=200
        assert value(q,"sync_total",t)=="81"
        r=repair(c)
        assert r["damaged"]==r["repaired"]==1,r
        c.ready(n)
        assert not c.status(n)["slots"]["0"]["damaged"]
        clean(c)
        c.stop(n,kill=True)
        c.start(n)
        c.ready(n)
        clean(c)
        assert value(q,"sync_total",t)=="81"
        print("corrupt checkpoint quarantined, repaired, verified and restarted")


def replaced(binary,root):
    with cluster(binary,root,"replaced") as c:
        c.launch()
        q,w=c.urls[c.selects[0]],c.urls[c.inserts[0]]
        t=int(time.time()-10)*1000
        old,peer,other=c.nodes
        with isolated(c,c.inserts[0],peer):
            assert write(w,metric(t,55))[0]==204
        c.stop(old,kill=True)
        (c.root/old).rename(c.root/"unmounted")
        assert c.start(old,"--bootstrap").wait(timeout=6) != 0
        c.stop(old)
        c.start(old,"--recover-volume")
        eventually(lambda:http(c.urls[old]+"/-/ready")[0]==503)
        # The blank volume must not form a read quorum with the replica
        # that missed the only historical sample, even across a restart.
        with isolated(c,c.selects[0],other):
            assert http(q+"/api/v1/query?query=absent(sync_total)")[0]==503
        assert value(q,"sync_total",t)=="55"
        assert c.admin("preflight",check=False).returncode!=0
        c.stop(old,kill=True)
        c.start(old)
        eventually(lambda:http(c.urls[old]+"/-/ready")[0]==503)
        assert repair(c)["damaged"] == 1
        c.ready(old)
        clean(c)
        c.admin("preflight")
        with isolated(c,c.selects[0],other):
            assert value(q,"sync_total",t)=="55"
        print("blank replacement excluded, quarantine survived restart, re-enrolled after recovery")


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    ap.add_argument("--only",nargs="+")
    ap.add_argument("--work-dir",type=Path)
    args=ap.parse_args()
    with contextlib.ExitStack() as ctx:
        root=args.work_dir or Path(ctx.enter_context(tempfile.TemporaryDirectory()))
        for test in (modes, asynchronous, async_burst, async_recovery, handoff, independent,
                     divergent, resume, interrupted, damaged, replaced):
            if args.only is None or test.__name__ in args.only:
                test(args.binary,root)


if __name__=="__main__":
    main()
