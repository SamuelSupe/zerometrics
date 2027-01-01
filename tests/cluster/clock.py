"""A skewed storage node cannot drive retention. Failed windows protect raw input."""
from cluster import eventually, http, main, query, series, write
import otlp
import time


def clocks(c):
    c.cfg["policy"] = dict(backfill_window="12s", raw_retention="15s", tiers=[
        dict(name="local", interval="2s", retention="2m", rules=[
            dict(metric="zm_latency", kind="histogram", stats=["histogram", "count"])])])
    c.cfg["resources"]["max_clock_skew_ms"] = 1500
    c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    start = (int(time.time())-1)*1000
    probe = series({"__name__":"clock_probe"}, [(start, 11)])
    assert write(w, probe)[0] == 204
    skew = c.stores[1]
    node_key = str(c.status(skew)["node"])
    c.stop(skew)
    c.start(skew, env={"ZM_TEST_CLOCK_MS":"3600000"})
    eventually(lambda: http(c.urls[skew]+"/-/healthy")[0] == 200)
    # The isolated clock cannot obtain a fresh deployment witness,
    # including for tenant-authenticated storage diagnostics.
    assert http(c.urls[skew]+"/api/v1/status/cluster")[0] == 503
    assert http(c.urls[skew]+"/-/ready")[0] == 503
    eventually(lambda: c.complete() and node_key not in c.status()["members"] and c.status()["under_replicated"])
    assert query(q, "clock_probe")[0]["value"][1] == "11"
    assert write(w, series({"__name__":"clock_probe"}, [(start+500, 12)]))[0] == 204
    c.stop(skew, kill=True)
    c.start(skew)
    c.wait()
    assert not c.status(skew)["clock_skewed"]
    assert query(q,"clock_probe")[0]["value"][1] == "12"
    print("a one-hour-skewed volume was excluded, healthy owners kept serving raw data")

    end = (int(time.time())//2-1)*2000
    exp = otlp.exponential((end-1500)*10**6, 1)
    histogram = exp.resource_metrics[0].scope_metrics[0].metrics[0].exponential_histogram
    histogram.aggregation_temporality = 2
    p = histogram.data_points[0]
    p.scale = 1
    p.start_time_unix_nano = (end-1900)*10**6
    assert otlp.push(w, exp) == 0
    explicit = otlp.request(otlp.pb.Metric(name="zm_latency", histogram=otlp.pb.Histogram(
        aggregation_temporality=2, data_points=[otlp.pb.HistogramDataPoint(
            start_time_unix_nano=(end-1900)*10**6, time_unix_nano=(end-500)*10**6,
            count=2, sum=3.0, explicit_bounds=[1.0], bucket_counts=[1, 1])])))
    assert otlp.push(w, explicit) == 0

    def blocked():
        return all(any(g["blocked"] for g in c.status(n)["slots"].values()) for n in c.stores)
    eventually(blocked, timeout=12)
    eventually(lambda: time.time()*1000 > end+17500, timeout=23)
    assert blocked()
    c.admin("checkpoint")
    for name in c.stores:
        c.stop(name, kill=True)
    for name in c.stores:
        c.start(name)
    c.wait()
    # Retention hides the data from user queries, while physical input
    # for the failed window must remain available after a crash.
    assert blocked()
    assert not query(q, "zm_latency[1m]", end/1000)
    for node in c.stores:
        cells = c.status(node)["slots"].values()
        assert sum(s["points"] for s in cells if s["blocked"]) >= 2, cells
    assert write(w, series({"__name__":"after_block"}, [(int(time.time())*1000, 13)]))[0] == 204
    assert query(q, "after_block")[0]["value"][1] == "13"
    print("incompatible histogram window blocked expiry without stopping independent writes, raw values survived restart")


if __name__ == "__main__":
    main(clocks)
