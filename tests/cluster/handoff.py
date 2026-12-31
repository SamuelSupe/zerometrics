"""Per-slot W3 replacement on independent volumes in four or three zones."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import itertools
import json
import signal
from pathlib import Path
import tempfile
import time
from cluster import Cluster, eventually, get, http, series, write
from shared_nothing import counters, isolated, metric, pause, value
import multi
import otlp
import raw_archive


def four(c):
    for i, node in enumerate(c.cfg["storage"]):
        node.update(standby=False, zone=f"zone-{i}")
    c.config()
    c.launch()
    status = c.status()
    assert status["read_copies"] == 2 and status["write_copies"] == 3
    items = status["route"]["ring"]["ranges"]
    # Discover the fourth journal by actual storage application. The primary
    # owner order is independent of process startup order and CPU type.
    t = int(time.time()-250)*1000
    assert write(c.urls[c.inserts[0]], metric(t, 1))[0] == 204
    def writes(node):
        return counters(c.urls[node], "storage_wal_entries_total")[0]
    owners = [n for n in c.nodes if writes(n)]
    assert len(owners) == 3, [(n,writes(n)) for n in c.nodes]
    reserve, = set(c.nodes) - set(owners)
    assert len(items)==1 and set(items[0]["owners"]) == set(items[0]["spares"][0]["replaces"])
    return owners, reserve, t


def exercise(c):
    owners, reserve, t = four(c)
    w0, w1 = (c.urls[i] for i in c.inserts)
    q = c.urls[c.selects[0]]
    # A normal W3 must leave the fourth journal untouched.
    assert counters(w0, "handoff_sent_total") == (0,)
    c.stop(owners[0], kill=True)
    gate, marker = pause(c, reserve, "WAL_SYNC")
    with ThreadPoolExecutor() as pool:
        result = pool.submit(write, w0, metric(t+1000, 2))
        try:
            eventually(marker.exists, 4)
            assert not result.done(), "acknowledged a replacement before its fsync"
            assert counters(c.urls[reserve], "handoff_received_total", "handoff_committed_total") == (1, 0)
        finally:
            gate.unlink(missing_ok=True)
        response = result.result(timeout=5)
        assert response[0] == 204, response
    assert counters(c.urls[reserve], "handoff_committed_total") == (1,)
    # Retries, stateful data and metadata must follow the same rule.
    assert write(w0, metric(t+1000, 2))[0] == 204
    # An original owner is still offline. Lose one of the three remaining
    # metadata replies *after* it commits and require an idempotent retry.
    dropped = c.root/"links"/f"{c.inserts[0]}--{reserve}-drop-metadata-ack"
    dropped.parent.mkdir(exist_ok=True)
    dropped.touch()
    assert otlp.push(w0, otlp.delta((t+60000)*10**6, 2)) == 0
    assert not dropped.exists()
    assert otlp.push(w0, otlp.exponential((t+60000)*10**6, 2)) == 0
    assert value(q, "sum_over_time(sync_total[5m])", t+2000) == "3"
    assert value(q, "histogram_count(zm_latency)", t+61000) == "2"
    assert "zm_delta_total" in get(q, "metadata")
    c.start(owners[0])
    c.wait()
    # Different gateways disagree about the unavailable owner.
    for i, failed in enumerate(owners[1:], start=1):
        with isolated(c,c.inserts[i%2],failed):
            w = (w0,w1)[i%2]
            ts = t+(i+1)*1000
            assert write(w, metric(ts, i+2))[0] == 204
            assert otlp.push(w, otlp.delta((t+(i+1)*60000)*10**6, i+2)) == 0
    assert counters(c.urls[reserve],"handoff_received_total")[0] >= 5
    # No clean close or checkpoint before restart.
    for n in c.nodes:
        c.stop(n, kill=True)
    for n in c.nodes:
        c.start(n)
    c.wait()
    for failed in c.nodes:
        with isolated(c,c.selects[0],failed):
            assert value(q, "sum_over_time(sync_total[5m])", t+4000) == "10"
            assert value(q, "zm_delta_total", t+181000) == "9"
    for pair in itertools.combinations(owners, 2):
        with isolated(c,c.selects[0],*pair):
            assert http(q+"/api/v1/query?query=sync_total")[0] == 503
    with isolated(c,c.inserts[0],owners[0],reserve):
        assert write(w0, metric(t+7000, 9, "uncertain"))[0] == 503
    assert c.admin("repair","--verify-only",check=False).returncode
    report = json.loads(c.admin("repair").stdout)
    assert report["repaired"] >= 1, report
    c.admin("repair","--verify-only")
    assert counters(c.urls[reserve],"handoff_retired_total") == (0,)
    time.sleep(1.05)
    # A racing write invalidates the prior retention proof.
    with isolated(c,c.inserts[0],owners[0]):
        assert write(w0, metric(t+5000, 5))[0] == 204
    c.admin("repair")
    assert counters(c.urls[reserve],"handoff_retired_total") == (0,)
    time.sleep(1.05)
    # Healthy collectors resend identical metadata on every scrape. A
    # newer family order with unchanged contents is not a new hint.
    assert otlp.push(w1, otlp.delta((t+240000)*10**6, 7)) == 0
    c.admin("repair")
    assert counters(c.urls[reserve],"handoff_retired_total") == (1,)
    c.admin("repair","--verify-only")
    assert value(q,"sum_over_time(sync_total[5m])",t+6000)=="15"
    assert value(q, "zm_delta_total", t+241000)=="16"
    print("W3 native fast path, withheld spare fsync, differing faults, restart, Delta, histogram, R2, handoff and safe retirement passed")


def sealed(c):
    c.cfg["policy"].update(backfill_window="20s", raw_retention="22s", tiers=[
        dict(name="short", interval="2s", retention="2m", rules=[
            dict(metric="rooms", kind="gauge", group_by=[], stats=["sum", "count"])])])
    for i, node in enumerate(c.cfg["storage"]):
        node.update(standby=False, zone=f"zone-{i}")
    c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    names = {c.status(n)["node"]: n for n in c.nodes}
    ring = c.status()["route"]["ring"]["ranges"][0]
    owner = names[ring["owners"][0]]
    spare = names[ring["spares"][0]["node"]]
    end = (int(time.time() // 2) - 6) * 2000
    before = b"".join(series({"__name__": "rooms", "id": str(n)}, [(end-1500, n)]) for n in (3, 1, 2))
    assert write(w, before)[0] == 204
    c.stop(owner, kill=True)
    # This event shares a series and a window with the prefix but is the
    # only one the temporary owner has seen in that window.
    assert write(w, series({"__name__": "rooms", "id": "3"}, [(end-900, 4)]))[0] == 204
    online = [n for n in c.nodes if n != owner]
    eventually(lambda: all(c.status(n)["slots"]["0"]["retention_waiting"] for n in online), 16)
    assert value(q, "rooms:zm:short:sum", end) == "10"
    stamp = int(time.time()*1000)
    assert write(w, series({"__name__": "rooms", "id": "5"}, [(stamp, 5)]))[0] == 204
    assert counters(c.urls[spare], "handoff_committed_total") == (2,)
    c.start(owner)
    c.wait()
    report = json.loads(c.admin("repair").stdout)
    assert report["repaired"] > 0 and report["verified"] == 1, report
    # Once all journals have sealed independently, the shorter history
    # cannot invalidate rollups already proven complete by native owners.
    time.sleep(1.2)
    eventually(lambda: c.admin("repair", "--verify-only", check=False).returncode == 0, 8)
    assert counters(c.urls[spare], "handoff_retired_total") == (0,)
    # A maintenance commit on the spare restarts its grace period.
    # Every subsequent check must succeed without rebuilding an owner.
    deadline = time.monotonic() + 10
    while True:
        report = json.loads(c.admin("repair").stdout)
        assert report["repaired"] == 0, report
        if counters(c.urls[spare], "handoff_retired_total") == (1,):
            break
        assert time.monotonic() < deadline, report
        time.sleep(.4)
    c.admin("repair", "--verify-only")
    assert value(q, "rooms:zm:short:sum", end) == "10"
    assert value(q, "rooms:zm:short:count", end) == "4"
    assert value(q, 'rooms{id="5"}', stamp) == "5"
    print("partial hint reclaimed with verified sealed history and no repeated owner rebuilds")


def cold(c, *, restart=None):
    # Move the spare to native ownership while an original owner is down.
    # Both the cold subset and the prefix absent from the hint must survive.
    bucket = c.root/"objects"
    c.cfg.update(raw_archive.config(c.root, dict(service="fs", root=str(bucket))))
    policy = c.cfg["tenants"][0]["policy"]
    policy["backfill_window"] = policy["raw_storage"]["evict_after"] = "6s"
    c.cfg["tenants"].append(dict(id="202", name="other"))
    for i, node in enumerate(c.cfg["storage"]):
        node.update(standby=False, zone=f"zone-{i}")
    c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    names = {c.status(n)["node"]: n for n in c.nodes}
    ring = c.status()["route"]["ring"]["ranges"][0]
    failed = names[ring["owners"][0]]
    spare = names[ring["spares"][0]["node"]]
    first = int(time.time()*1000)-2500
    assert write(w, metric(first, 3))[0] == 204
    c.stop(failed, kill=True)
    t = raw_archive.write_all(w)
    assert multi.write(w,"202",[(t,29)])[0] == 204
    assert counters(c.urls[spare], "handoff_committed_total")[0] >= 4
    def check():
        raw_archive.verify(q,t)
        assert value(q, "sync_total", first) == "3"
        assert multi.values(q,"202","same",time=t/1000)[0]["value"][1]=="29"
        assert multi.values(q,"202","archived",time=(t+1000)/1000) == []
    check()
    def objects(n):
        path = bucket/c.cfg["cluster_id"]/"nodes"/n/"tenants"/"101"
        return list(path.glob("shards/*/raw/**/*.zms"))
    eventually(lambda: all(objects(n) for n in c.nodes if n != failed), 30)
    eventually(lambda: raw_archive.archived(q), 20)
    check()
    initial = c.root/"initial.yaml"
    initial.write_bytes(c.path.read_bytes())
    initial.with_suffix(".pub").write_bytes(c.public.read_bytes())
    c.cfg["previous"] = {n:100 for n in c.nodes}
    for node in c.cfg["storage"]:
        node["weight"] = 10000 if node["id"] == spare else 1
    draft = c.candidate("promote-spare")
    assert json.loads(c.publish(draft).stdout)["isolated"] == [failed]
    dual = draft.with_suffix(".active")
    dual.with_suffix(".pub").write_bytes(c.public.read_bytes())
    check()
    del c.cfg["previous"]
    result = json.loads(c.publish(c.candidate("cut")).stdout)
    assert result["isolated"] == [failed] and result["coverage_digest"],result
    assert spare in [names[n] for n in c.status()["route"]["ring"]["ranges"][0]["owners"]]
    check()
    current, c.path = c.path, initial
    c.start(failed)
    eventually(lambda: http(c.urls[failed]+"/-/healthy")[0]==200)
    c.admin("catch-up","--to",failed,"--next-config",dual)
    c.path = dual
    c.admin("catch-up","--to",failed,"--next-config",current)
    c.path = current
    c.wait()
    c.admin("repair")
    c.admin("repair","--verify-only")
    c.admin("checkpoint")
    if restart is not None:
        restart()
    else:
        for n in c.nodes:
            c.stop(n, kill=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
    check()
    print("cold handoff promoted with missing history, two tenants, Delta, histogram and restart passed")


def stalled(c):
    owners, spare, t = four(c)
    missing = owners[0]
    process = c.processes[missing]
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    # A stopped process leaves all of its TCP connections open. It cannot
    # answer discovery, metadata, publication or data RPCs until resumed.
    process.send_signal(signal.SIGSTOP)
    try:
        assert write(w, metric(t+1000, 2))[0] == 204
        assert counters(c.urls[spare], "handoff_received_total")[0] == 1
        assert otlp.push(w, otlp.delta((t+60000)*10**6, 7)) == 0
        assert value(q, "sum_over_time(sync_total[5m])", t+1000) == "3"
        assert "zm_delta_total" in get(q, "metadata")
        # Hold back the projected receipt to observe the stale storage in
        # isolation before its local configuration changes.
        mounted = c.path
        c.path = c.root/"publisher.yaml"
        c.path.write_bytes(mounted.read_bytes())
        c.path.with_suffix(".pub").write_bytes(c.public.read_bytes())
        renewed = json.loads(c.publish(c.candidate("renew"), timeout=30).stdout)
        assert renewed["isolated"] == [missing] and renewed["rolling"], renewed
        assert write(w, metric(t+2000, 3))[0] == 204
        assert value(q, "sum_over_time(sync_total[5m])", t+2000) == "6"
    finally:
        process.send_signal(signal.SIGCONT)
    eventually(lambda: http(c.urls[missing]+"/-/healthy")[0] == 200)
    assert http(c.urls[missing]+"/-/ready")[0] == 503
    # The projected, completed receipt catches up the lagging storage.
    mounted.write_bytes(c.path.read_bytes())
    c.wait()
    c.admin("repair")
    c.admin("repair", "--verify-only")
    assert value(q, "zm_delta_total", t+61000) == "7"
    print("unresponsive live owner, W3, OTLP metadata, signed renewal, projected rejoin and repair passed")


def zonal(c):
    # A spare in zone A cannot replace a failed owner in zone B when
    # every accepted write must span three distinct failure domains.
    for i, node in enumerate(c.cfg["storage"]):
        node.update(standby=False, zone=f"z{i%3}")
    c.config()
    c.launch()
    status = c.status()
    assert status["w3_single_failure_slots"] == 1
    layout, = status["route"]["ring"]["ranges"]
    names = {c.status(n)["node"]: n for n in c.nodes}
    zone = {n["id"]: n["zone"] for n in c.cfg["storage"]}
    pairs = {names[owner]: names[spare["node"]] for spare in layout["spares"]
             for owner in spare["replaces"]}
    assert len(pairs) == len(set(pairs.values())) == 3, pairs
    assert all(zone[a]==zone[b] for a,b in pairs.items())
    gateway = c.inserts[0]
    w, q = c.urls[gateway], c.urls[c.selects[0]]
    t = int(time.time()-15)*1000
    for i, (owner, alternate) in enumerate(pairs.items(), 1):
        with isolated(c, gateway, owner):
            assert write(w, metric(t+i, i))[0] == 204
        assert counters(c.urls[alternate], "handoff_received_total") == (1,)
    assert value(q, "sum_over_time(sync_total[1m])", t+5) == "6"
    # There are still four available journals. With two primaries gone,
    # accepting two spare votes would break intersection with native R2.
    with isolated(c, gateway, *list(pairs)[:2]):
        assert write(w, metric(t+6, 9, "uncertain"))[0] == 503
        # Metadata is replicated independently, before the sample batch.
        # The same two missing owners must also prevent its W3, even after
        # a retry. No Delta sample may run ahead of that decision.
        delta = otlp.delta(t*10**6, 13, name="uncovered_total")
        code, _, _ = http(w+"/v1/metrics", delta.SerializeToString(),
                          {"Content-Type": "application/x-protobuf"})
        assert code == 503, code
    c.admin("repair")
    c.admin("repair","--verify-only")
    assert value(q, "sum_over_time(sync_total[1m])", t+7) == "6"
    assert value(q, "absent(uncovered_total)", t+7) == "1"
    print("three-zone owner-specific replacements, single-spare vote limit and read intersection passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--binary",required=True)
    p.add_argument("--only",choices=["four","zonal","stalled","sealed","cold"])
    args = p.parse_args()
    for name, extra, test in [("four",1,exercise),("zonal",3,zonal),("stalled",1,stalled),("sealed",1,sealed),("cold",1,cold)]:
        if args.only in (None,name):
            with tempfile.TemporaryDirectory() as root, Cluster(args.binary,Path(root),extra=extra,
                    shards=1,slots=1,mode="all",resources={"handoff_grace_secs":1}) as c:
                test(c)
