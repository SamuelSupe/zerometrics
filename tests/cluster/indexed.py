"""An old dictionary cut and a concurrently extended log must reconstruct the same IDs."""
from collections import Counter
import os
import signal
import time
from cluster import eventually, http, main, query, series, write
from e2e import KERNEL_ARCH, expect_byte_shuffle


def indexed(c):
    c.cfg["indexed_log"] = True
    c.cfg["resources"].update(snapshot_entries=12, working_set_mib=8, snapshot_bytes=250000)
    c.config()
    c.launch()
    t = int(time.time()) - 180
    expected = {}

    def submit(k, count):
        # Alternate contiguous and scattered IDs, plus a growing suffix of
        # new labels and a late point. Re-send identical samples via a peer.
        ids = list(range(count))
        if k % 3 == 2:
            ids.reverse()
        # Span five significant XOR bytes on a contiguous dictionary run.
        def value(i):
            return 10_000_000 + i * 3_000_001 if k == 1 else 1000*k+i
        data = b"".join(series({"__name__": "cut", "host": str(i)},
                               [((t+k)*1000, value(i))]) for i in ids)
        assert write(c.urls[c.inserts[k % 2]], data)[0] == 204
        if k % 7 == 0:
            assert write(c.urls[c.inserts[(k+1) % 2]], data)[0] == 204
        for i in ids:
            expected.setdefault(str(i), []).append([t+k, str(value(i))])

    def check():
        rows = query(c.urls[c.selects[1]], "cut[5m]", t+100)
        assert len(rows) == len(expected)
        for row in rows:
            host = row["metric"]["host"]
            assert row["values"] == sorted(expected[host]), host
        return True

    for k in range(64):
        submit(k, 512 + k//4*8)
        if k == 1 and KERNEL_ARCH in ("aarch64", "x86_64"):
            metrics = [line for n in c.stores
                       for line in http(c.urls[n]+"/metrics")[2].decode().splitlines()
                       if line.startswith('zerometrics_zerolang_calls_total{')]
            if metrics:
                counts = Counter()
                for line in metrics:
                    counts[line.split('"')[1]] += int(line.split()[-1])
                required = {"replica_gather", "head_run"}
                if expect_byte_shuffle():
                    required.update(("pack_wide", "indexed_expand"))
                assert all(counts[name] > 0 for name in required), counts
                print("indexed native calls", {k: v for k, v in counts.items() if v})
    submit(-1, 512)
    def references(metric):
        return [next(int(line.split()[-1]) for line in http(c.urls[n]+"/metrics")[2].decode().splitlines()
                     if line.startswith("zerometrics_label_reference_"+metric+"_total ")) for n in c.stores]
    if c.cfg.get("grouped_log"):
        # Warm an unchanged label order on both gateways. The original
        # digest must survive fallback if a replica then loses its cache.
        for k in (66,67,69,70):
            submit(k,632)
        eventually(lambda: min(references("hits")) > 0)
        assert check()
    eventually(lambda: all(any(g["checkpoint"] >= 12 and g["series"] for g in c.status(n)["slots"].values())
                           for n in c.stores))
    assert check()
    for n in c.stores:
        c.processes[n].send_signal(signal.SIGKILL)
    # Reuse the original insert and query processes across a change of CPU.
    c.binary = os.getenv("ZM_TEST_RESTART_BINARY", c.binary)
    for n in c.stores:
        assert c.processes.pop(n).wait(timeout=10) == -signal.SIGKILL
        c.start(n)
    c.wait()
    eventually(check)
    submit(65, 632)
    if c.cfg.get("grouped_log"):
        submit(73,632)
        eventually(lambda: min(references("misses")) > 0)
        submit(75,632)
        eventually(lambda: min(references("hits")) > 0)
    assert check()
    print("indexed dictionary prefixes, duplicate, late and reordered batches survived recovery")


if __name__ == "__main__":
    main(indexed)
