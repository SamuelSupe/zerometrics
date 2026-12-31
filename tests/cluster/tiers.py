"""Event-time windows must survive publication, raw expiry and recovery."""
from cluster import eventually, get, main, query, series, write
import time
import otlp

POLICY = dict(wal="sync", backfill_window="30s", raw_retention="34s", tiers=[
    dict(name="short", interval="2s", retention="3m", rules=[
        dict(metric="room", kind="gauge", group_by=["region"],
             stats=["min", "max", "sum", "count", "first", "last", "first_time", "last_time"]),
        dict(metric="events_total", kind="counter", group_by=[], stats=["increase", "resets", "count"]),
        dict(metric="zm_latency", kind="histogram", group_by=[], stats=["histogram", "sum", "count"])
    ])])


def tiers(c):
    c.cfg["policy"] = POLICY
    c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[-1]]
    end = (int(time.time())//2-1)*2000
    left, middle, right = end-1800, end-1000, end-100
    data = b"".join(
        series({"__name__": "room", "instance": str(i), "region": str(i % 2)},
               [(left, i+1), (right, i+2)]) +
        series({"__name__": "events_total", "instance": str(i)}, [(left, 100), (middle, 1), (right, 8)])
        for i in range(64))
    assert write(w, data)[0] == 204

    def val(expr):
        records = query(q, expr, end/1000)
        return {r["metric"].get("region"): float(r["value"][1]) for r in records}

    def check(extra=False):
        assert val("room:zm:short:count") == {"0": 64 + int(extra), "1": 64}
        assert val("room:zm:short:first") == {"0": 1.0, "1": 2.0}
        assert val("room:zm:short:last") == {"0": 2.0, "1": 3.0}
        assert val("room:zm:short:first_time") == {"0": left/1000, "1": left/1000}
        assert val("room:zm:short:last_time") == {"0": right/1000, "1": right/1000}
        assert val("room:zm:short:sum") == {"0": 2080+int(extra)*99, "1": 2144}
        assert val("events_total:zm:short:increase") == {None: 512}
        assert val("events_total:zm:short:resets") == {None: 64}
        assert val('room:zm:short:sum{instance!=""}') == {}
        assert get(q, "label/region/values", **{"match[]": "room:zm:short:sum", "start": left/1000,
                                               "end": end/1000}) == ["0", "1"]
        return True
    check()
    print("per-source counter resets, timestamp ties, projection and grouped floats passed")
    hist = otlp.exponential(right*10**6, 2)
    entries = hist.resource_metrics[0].scope_metrics[0].metrics[0].exponential_histogram.data_points
    for i in range(15):
        entries.add().CopyFrom(entries[0])
    for i, e in enumerate(entries):
        e.start_time_unix_nano = left*10**6
        e.attributes.add(key="instance").value.int_value = i
    assert otlp.push(w, hist) == 0

    def buckets():
        assert val("histogram_count(zm_latency:zm:short:histogram)") == {None: 32}
        assert val("histogram_sum(zm_latency:zm:short:histogram)") == {None: 48}
        return True

    buckets()
    # Wait for the first payload to leave the live heads on each owner.
    # A fixed sleep can race either publication or the backfill deadline.
    def published():
        totals = {n: 0 for n in c.stores}
        for slot in get(q, "status/usage")["shards"]:
            for replica in slot["replicas"]:
                totals[replica["node"]] += replica["rawBlockSamples"]
        return all(n >= 64*5 for n in totals.values())
    eventually(published, timeout=20)
    check()
    late = write(w, series({"__name__": "room", "instance": "0", "region": "0"}, [(middle, 99)]))
    assert late[0] == 204, (late[0], late[2])
    check(True)
    eventually(lambda: not query(q, "room[2s]", end/1000), timeout=45)
    check(True)
    buckets()
    assert write(w, data)[0] == 400
    c.admin("checkpoint")
    for n in c.stores:
        c.stop(n, kill=True)
    for n in c.stores:
        c.start(n)
    c.wait()
    check(True)
    buckets()
    print("late revision, inter-shard histogram, raw expiry, retained grouped state and crash recovery passed")


if __name__ == "__main__":
    main(tiers)
