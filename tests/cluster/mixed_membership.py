"""Mixed Linux W3 releases with one isolated owner throughout a resize."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import tempfile
import time
from cluster import eventually, get, http, series, write
from mixed_release import Mixed, binaries
from shared_nothing import counters, value
from generations import verify
from handoff import cold
import multi
import otlp


def resize(c):
    c.translated.update({"store-2", "store-4"})
    for i, node in enumerate(c.cfg["storage"]):
        node.update(standby=(i == 4), zone=f"zone-{i}")
    c.cfg["tenants"].append(dict(id="202", name="second"))
    c.config()
    c.launch()
    # Use logical one-minute intervals within the two-hour backfill
    # window without waiting for real minutes to pass.
    t = int(time.time() - 3600) * 1000
    count = 0
    lost = c.nodes[1]
    gateways = c.inserts + c.selects
    live = {name: c.processes[name].pid for name in c.processes if name != lost}
    seen = []

    def save():
        saved = c.root / f"g{len(seen)+1}.yaml"
        saved.write_bytes(c.path.read_bytes())
        saved.with_suffix(".pub").write_bytes(c.public.read_bytes())
        seen.append(saved)

    def check():
        ts = (t + count * 60000) / 1000 + 1
        expected = count*(count+1)//2
        for selector in c.selects:
            url = c.urls[selector]
            for expr, answer in [
                ("count(test_value)", 32), ("sum(test_value)", 496+count*32),
                ("sum(count_over_time(test_value[1h]))", count*32),
                ("zm_delta_total", expected), ("histogram_count(zm_latency)", expected),
            ]:
                got = value(url, expr, ts*1000)
                assert got == str(answer), (selector, count, expr, got, answer)
            assert "zm_delta_total" in get(url, "metadata")
            other = multi.values(url, "202", "sum_over_time(same[1h])", time=ts)
            assert other[0]["value"][1] == str(1000*expected), other
            assert not multi.values(url, "202", "test_value", time=ts)

    def cycle():
        nonlocal count
        count += 1
        writer = c.urls[c.inserts[count%2]]
        ts = t+count*60000
        batch = b"".join(series({"__name__":"test_value", "n":str(j)}, [(ts, count+j)])
                         for j in range(32))
        for _ in range(2):
            assert write(writer, batch)[0] == 204
            assert multi.write(writer, "202", [(ts, 1000*count)])[0] == 204
            assert otlp.push(writer, otlp.delta(ts*10**6, count)) == 0
            assert otlp.push(writer, otlp.exponential(ts*10**6, count)) == 0
        check()

    save()
    cycle()
    c.stop(lost, kill=True)
    cycle()
    with ThreadPoolExecutor(max_workers=1) as pool:
        for generation in range(2, 6):
            if generation % 2 == 0:
                c.cfg["previous"] = {n["id"]:n.get("weight", 100)
                                     for n in c.cfg["storage"] if not n["standby"]}
                c.cfg["storage"][4]["standby"] = generation == 4
                c.cfg["shard_count"] = 8 if generation == 2 else 4
            else:
                del c.cfg["previous"]
            draft = c.candidate("next"+str(generation))
            task = pool.submit(c.publish, draft)
            before = count
            while count < before + 3 and not task.done():
                cycle()
                if count < before + 3:
                    time.sleep(.55)
            assert count > before, task.result()
            receipt = json.loads(task.result(timeout=90).stdout)
            assert receipt["completed"] and receipt["rolling"] and receipt["isolated"] == [lost], receipt
            for name in gateways:
                status = c.status(name)
                assert status["generation"] == generation
                assert status["w3_single_failure_slots"] == 8 and status["write_copies"] == 3
            assert live == {name: c.processes[name].pid for name in live}
            save()
            cycle()
            print("generation", generation, "confirmed, isolated", lost, "exact input groups", count)
    hints = sum(counters(c.urls[n], "handoff_committed_total")[0] for n in c.nodes if n != lost)
    assert hints > 0
    active = c.path
    c.path = seen[0]
    c.start(lost)
    eventually(lambda: http(c.urls[lost]+"/-/healthy")[0] == 200)
    assert http(c.urls[lost]+"/-/ready")[0] == 503
    assert http(c.urls[lost]+"/metrics")[0] == 503
    for i in range(4):
        c.path = seen[i]
        c.admin("catch-up", "--to", lost, "--next-config", seen[i+1])
        if i < 3:
            assert http(c.urls[lost]+"/-/ready")[0] == 503
        check()
    c.path = active
    c.wait()
    verify(c, 5)
    c.admin("repair")
    c.admin("repair", "--verify-only")
    check()
    c.admin("checkpoint")
    c.exchange()
    verify(c, 5)
    check()
    cycle()
    c.admin("repair", "--verify-only")
    for n in c.nodes:
        assert counters(c.urls[n], "rpc_calls_total") == (0,)
    print(json.dumps(dict(generations=5, active=[4,5,4], isolated=lost, committed_handoffs=hints,
                          groups=count, float_samples=32*count, other_tenant_samples=count,
                          delta=count*(count+1)//2, histogram_count=count*(count+1)//2,
                          architecture_swapped=True, operation_errors=0)))


if __name__ == "__main__":
    arm, x86 = binaries()
    with tempfile.TemporaryDirectory() as tmp, Mixed(
        arm, x86, Path(tmp), shards=4, slots=8, mode="all", extra=2,
        resources={"request_timeout_ms": 9000, "handoff_grace_secs": 1},
    ) as cluster:
        resize(cluster)
    with tempfile.TemporaryDirectory() as tmp, Mixed(
        arm, x86, Path(tmp), shards=1, slots=1, mode="all", extra=1,
        resources={"request_timeout_ms": 9000},
    ) as cluster:
        cluster.translated.add("store-2")
        cold(cluster, restart=cluster.exchange)
        cluster.admin("repair", "--verify-only")
        for node in cluster.nodes:
            assert counters(cluster.urls[node], "rpc_calls_total") == (0,)
        print("cold storage, readers and writers exchanged CPU architecture, verification clean")
