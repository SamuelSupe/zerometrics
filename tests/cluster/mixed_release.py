"""Mixed Linux release builds must agree on placement, data and local volume format."""
import argparse
import json
import os
from pathlib import Path
import tempfile
import time

from cluster import Cluster, get, query, series, write
from shared_nothing import clean, counters, repair
import otlp


class Mixed(Cluster):
    def __init__(self, arm, x86, root, **config):
        options = dict(shards=2, slots=4, resources={"request_timeout_ms": 6000})
        super().__init__(arm, root, **(options | config))
        self.x86 = ["/usr/x86_64-linux-gnu/lib/ld-linux-x86-64.so.2",
                    "--library-path", "/usr/x86_64-linux-gnu/lib", str(x86)]
        self.translated = {"store-1", "insert-0", "select-1", "admin-0"}

    def command(self, name, *args):
        argv = super().command(name, *args)
        return self.x86 + argv[1:] if name in getattr(self, "translated", ()) else argv

    def exchange(self):
        for n in list(self.processes)[::-1]:
            self.stop(n, kill=True)
        self.translated = {*self.nodes, *self.inserts, *self.selects, "admin-0"} - self.translated
        self.launch(restored=True)


def check(c, t, count):
    for n in c.selects:
        q = c.urls[n]

        def read(expr):
            result = query(q, expr, t/1000+1)
            assert len(result) == 1, (n, expr, result)
            return result[0]["value"][1]

        assert read("count(mixed_read_total)") == "80"
        assert read("sum(count_over_time(mixed_read_total[5m]))") == str(80 * count)
        assert read("sum(mixed_read_total)") == str(sum(range(80)) + 80 * count)
        total = str(sum(range(1, count + 1)))
        assert read("zm_delta_total") == total
        assert read("histogram_count(zm_latency)") == total
        if count == 3:
            assert read("sum(increase(mixed_read_total[180s]))") == "240"
        assert "zm_delta_total" in get(q, "metadata")
    print("both gateways agree on", count, "points per series, histogram, Delta and metadata")


def exercise(c):
    c.launch()
    t = int(time.time() - 10) * 1000
    # Leave complementary gaps and retry each batch on the surviving pair.
    for i, n in enumerate(c.nodes):
        c.stop(n, kill=True)
        w = c.urls[c.inserts[i % 2]]
        ts = t - (2 - i) * 60000
        payload = b"".join(series({"__name__": "mixed_read_total", "index": str(j), "job": "mixed"},
                                  [(ts, j+i+1)]) for j in range(80))
        for _ in range(2):
            res = write(w, payload)
            assert res[0] == 204, res
            for encode in (otlp.delta, otlp.exponential):
                assert otlp.push(w, encode(ts * 10**6 + 89, i+1)) == 0
        check(c, t, i+1)
        c.start(n)
        c.ready(n)
    c.wait()
    check(c, t, 3)
    report = repair(c)
    assert report["repaired"] >= 3 and report["divergent"] >= 1, report
    print("mixed-owner repair", json.dumps(report, sort_keys=True))
    clean(c)
    c.admin("checkpoint")
    check(c, t, 3)
    assert all(counters(c.urls[n], "rpc_calls_total") == (0,) for n in c.nodes)
    c.exchange()
    check(c, t, 3)
    clean(c)
    assert all(counters(c.urls[n], "rpc_calls_total") == (0,) for n in c.nodes)
    print("all roles exchanged architecture after checkpoint and SIGKILL, no outbound storage RPC, clean digests")


def binaries():
    p = argparse.ArgumentParser()
    p.add_argument("--arm", type=Path, required=True)
    p.add_argument("--x86", type=Path, required=True)
    args = p.parse_args()
    if "orbstack" not in os.uname().release.lower() or os.uname().machine != "aarch64":
        p.error("Run in an ARM64 OrbStack guest with x86_64 translation")
    for binary, machine in ((args.arm, 183), (args.x86, 62)):
        with binary.open("rb") as f:
            header = f.read(20)
        assert header[:6] == b"\x7fELF\x02\x01" and int.from_bytes(header[18:], "little") == machine, binary
    return args.arm.resolve(), args.x86.resolve()


if __name__ == "__main__":
    arm, x86 = binaries()
    with tempfile.TemporaryDirectory() as tmp, Mixed(arm, x86, Path(tmp)) as cluster:
        exercise(cluster)
