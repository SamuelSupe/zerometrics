"""Use real senders against the split read and write roles."""
from cluster import get, http, main, query, series, write
from e2e import field, real_sender, sample
import os
import otlp
import time


def protocols(c):
    buffered = os.getenv("ZM_COMPAT_WRITE_MODE") == "async"
    if buffered:
        c.cfg["write_mode"] = "async"
        c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[-1]]
    assert http(w + "/api/v1/query?query=up")[0] == 404
    assert write(q, series({"__name__": "invalid"}, [(100, 1)]))[0] == 404
    assert http(c.urls[c.nodes[0]] + "/api/v1/query?query=up")[0] == 404
    # A dictionary too large for a single replicated install can never
    # succeed by replaying the original write. No sample may slip through.
    oversized = otlp.delta(time.time_ns(), 7, name="too_large_total")
    oversized.resource_metrics[0].scope_metrics[0].metrics[0].description = "x" * (4 << 20)
    status, headers, body = http(w+"/v1/metrics", oversized.SerializeToString(),
                                 {"Content-Type": "application/x-protobuf"})
    assert status == 400 and b"directory capacity" in body and "Retry-After" not in headers, status
    with otlp.grpc.insecure_channel(c.grpc[c.inserts[-1]]) as ch:
        try:
            otlp.MetricsServiceStub(ch).Export(oversized, timeout=8, metadata=otlp.tenancy.metadata())
        except otlp.grpc.RpcError as e:
            assert e.code() == otlp.grpc.StatusCode.INVALID_ARGUMENT and "directory capacity" in e.details(), e
        else:
            raise AssertionError("oversized metadata was accepted")
    assert not query(q, "too_large_total") and "too_large_total" not in get(q, "metadata")
    print("oversized metadata rejected before publication over HTTP and gRPC")
    otlp.sdk_export(w, c.grpc[c.inserts[-1]], q)
    otlp.collector(c.root, q, c.grpc[c.inserts[-1]])
    if buffered:
        admitted = [c.wait_ingress(n) for n in c.inserts]
    t = (int(time.time()) - 10) * 10**9 + 41
    for msg in [otlp.delta, otlp.exponential]:
        assert otlp.push(w, msg(t-120*10**9, 10)) == 0
    c.admin("checkpoint")
    for msg in [otlp.delta, otlp.exponential]:
        assert otlp.push(w, msg(t, 4)) == 0
    for n in c.stores:
        c.stop(n, kill=True)
    for n in c.stores:
        c.start(n)
    c.wait()
    with otlp.grpc.insecure_channel(c.grpc[c.inserts[-1]]) as ch:
        client = otlp.MetricsServiceStub(ch)
        for msg in [otlp.delta, otlp.exponential]:
            for data in [msg(t, 4), msg(t-60*10**9, 6)]:
                assert client.Export(data, timeout=8, metadata=otlp.tenancy.metadata()).partial_success.rejected_data_points == 0
        assert client.Export(otlp.delta(t, 5), timeout=8, metadata=otlp.tenancy.metadata()).partial_success.rejected_data_points == 1
    for expr in ["zm_delta_total", "histogram_count(zm_latency)"]:
        res = get(q, "query_range", query=expr, start=t//10**9-120, end=t//10**9, step="60s")
        assert [p[1] for p in res["result"][0]["values"]] == ["10", "16", "20"], res
    assert query(q, "histogram_sum(zm_latency)")[0]["value"][1] == "30"
    assert otlp.push(w, otlp.delta(t-90*10**9, 3)) == 1
    if buffered:
        # Stateful inputs and mixed out-of-window batches must return real
        # per-point outcomes even when plain floats are acknowledged early.
        symbols = b"".join(field(4, s) for s in ("", "__name__", "partial_total"))
        millis = t // 10**6
        row = field(1, b"\x01\x02") + field(2, sample(millis-8_000_000, 1)) + field(2, sample(millis, 2))
        status, headers, _ = write(w, symbols + field(5, row), 2)
        assert status == 400 and headers["X-Prometheus-Remote-Write-Samples-Written"] == "1"
        assert query(q, "partial_total")[0]["value"][1] == "2"
        assert [c.wait_ingress(n) for n in c.inserts] == admitted
        print("async Delta and native histogram outcomes, partial v2 sample counts and query visibility passed")
    otlp.summary_and_stale(w, t, q)
    assert "zm_delta_total" in get(q, "metadata")
    print("late Delta, cumulative histograms, API isolation and metadata passed")
    if buffered:
        before_sender = sum(c.wait_ingress(n) for n in c.inserts)
    real_sender("prometheus", c.root, w, q)
    if buffered:
        assert sum(c.wait_ingress(n) for n in c.inserts) > before_sender


if __name__ == "__main__":
    main(protocols)
