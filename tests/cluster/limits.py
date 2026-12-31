"""Check global budgets, read vector reuse, cancellation and identity rejection."""
from cluster import eventually, get, http, main, query, series, write
import json
import os
import tenancy
import subprocess
from concurrent.futures import ThreadPoolExecutor
import threading
import time
from urllib.parse import urlencode


def limits(c):
    c.cfg["query"].update(query_max_series=32, query_memory_mib=1)
    c.config()
    c.launch()
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    now = int(time.time()-1) * 1000

    def rejected(expr, want):
        url = q + "/api/v1/query?" + urlencode({"query":expr, "time":now/1000})
        code, _, body = http(url)
        assert code not in (200, 503) and want in json.loads(body)["error"], (code, body)

    def many(n):
        return b"".join(series({"__name__":"all_series", "x":str(i)}, [(now, i)]) for i in range(n))

    assert write(w, many(32))[0] == 204
    assert query(q, "count(all_series)")[0]["value"][1] == "32"
    assert len(get(q, "series", **{"match[]":"all_series"})) == 32
    assert write(w, many(33))[0] == 204
    rejected("count(all_series)", "series limit of 32")
    rejected("all_series", "series limit of 32")
    assert http(q+"/api/v1/series?match[]=all_series&limit=1")[0] == 422
    dense = b"".join(series({"__name__":"volume","host":str(i)},
                             [(now - j*1000, i+j) for j in reversed(range(1400))]) for i in range(32))
    assert write(w, dense)[0] == 204
    assert len(query(q, "volume[30m]", now/1000)) == 32
    rejected("sum_over_time(volume[30m]) + max_over_time(volume[30m])", "memory limit")
    print("global 32-series edge, uneven quota lending, repeated selector memory and label limits passed")

    done = threading.Event()
    commits = []

    def concurrent():
        while not done.is_set() and len(commits) < 240:
            n = len(commits)
            data = series({"__name__":"mutable"}, [(now-300+n, n)])
            if write(w, data)[0] != 204:
                break
            commits.append(n)
            done.wait(.01)

    thread = threading.Thread(target=concurrent)
    thread.start()
    try:
        eventually(lambda: commits)
        for _ in range(50):
            value = query(q, "sum(mutable) - sum(mutable)", now/1000)
            assert value[0]["value"][1] == "0", value
    finally:
        done.set()
        thread.join()
    assert len(commits) > 2

    def no_leases():
        for n in c.nodes:
            code, _, payload = http(c.urls[n]+"/metrics")
            if code != 200 or b"\nzerometrics_read_snapshots 0\n" not in payload:
                return False
        return True

    eventually(no_leases, timeout=5)
    print("same-shard selector consistency and release of all leases passed", len(commits), "concurrent commits")

    # Hold two local snapshot replies past the client's
    # deadline. Other nodes must not retain any part of a failed vector.
    (c.root/"links").mkdir(exist_ok=True)
    held = [c.root/"links"/(name+"-pause-read") for name in c.nodes[:2]]
    for flag in held:
        flag.touch()
    try:
        with ThreadPoolExecutor(3) as jobs:
            pending = [jobs.submit(http, q+"/api/v1/query?query=mutable&timeout=650ms") for _ in range(3)]
            eventually(lambda: not no_leases(), timeout=2)
            for future in pending:
                assert future.result()[0] != 200
        eventually(no_leases, timeout=4)
    finally:
        for flag in held:
            flag.unlink()
    assert len(query(q, "mutable", now/1000)) == 1
    print("incomplete read vectors released immediately after deadline")

    def bad(args, message):
        proc = subprocess.run([c.binary, *args], capture_output=True, text=True, timeout=5,
                              env={**os.environ, "RUST_BACKTRACE":"0"})
        assert proc.returncode != 0 and message in proc.stderr, (args, proc.stderr)

    opts = ["--config", c.path, "--check-config"]
    bad([*opts, "--role", "zm-insert", "--node-id", "select-0"], "identity")
    bad([*opts, "--role", "zm-storage", "--node-id", "store-0", "--wal", "async"], "WAL mode conflicts")
    c.stop(c.stores[0])
    root = c.root/c.stores[0]
    c.stop(c.stores[1])
    # Exercise the on-disk guard even when a separate local cluster
    # already owns the default diagnostics port.
    storage = ["--config", c.path, "--role", "zm-storage", "--http-addr", "127.0.0.1:0"]
    bad([*storage, "--node-id", "store-1", "--data-dir", root], "identity")
    bad([*storage, "--node-id", "store-0", "--bootstrap"], "already commissioned")
    bad(["--config", tenancy.local(c.root), "--data-dir",root,"--http-addr","127.0.0.1:0","--grpc-addr","127.0.0.1:0"], "standalone")
    # Valid client certificate, wrong deployment identity. No discovery and
    # no unguarded direct write to a storage process.
    for n in c.stores[:2]:
        c.start(n)
    c.wait()
    c.stop(c.inserts[1])
    c.cfg["cluster_id"] = "foreign"
    c.path = c.root/"foreign.yaml"
    c.sign(c.path)
    c.start(c.inserts[1], "--config-public-key", c.public, "--node-state-dir", c.root/"foreign-state")
    eventually(lambda: http(c.urls[c.inserts[1]]+"/-/healthy")[0] == 200)
    assert write(c.urls[c.inserts[1]], many(1))[0] == 503
    assert http(c.urls[c.inserts[1]]+"/-/ready")[0] == 503
    print("role separation, volume identity, WAL mode, bootstrap and cross-cluster rejection passed")


if __name__ == "__main__":
    main(limits)
