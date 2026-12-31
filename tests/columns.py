"""Cross-check sealed columns and uncheckpointed WAL across both kernel modes."""
import argparse
import math
import os
from pathlib import Path
import struct
import tempfile
import time

import tenancy
from e2e import expect_byte_shuffle, http, port, process, query, series, wait_ready, write


def number(bits):
    return struct.unpack("<d", struct.pack("<Q", bits))[0]


STALE = number(0x7ff0000000000002)
N = 2071


def fixture():
    # Force complete blocks, incomplete final groups, and nonzero byte offsets.
    values = {"linear": [float(4096 + k) for k in range(N)]}
    for width in range(1, 5):
        mask = (1 << (8 * width)) - 1
        values[str(width)] = [number(0x3ff0000000000000 ^ (((i * 0x9e3779b9) & mask) << 8))
                              for i in range(N)]
    varied = [math.cos(i) for i in range(N)]
    varied[37:43] = [float("nan"), STALE, -0., 0., math.inf, -math.inf]
    varied[2048] = STALE
    values["special"] = varied
    return values


def check(base, values, origin, lo, hi):
    rows = query(base, f"zm_column[{hi-lo+1}s]", origin + hi)
    assert len(rows) == len(values)
    assert {r["metric"]["shape"] for r in rows} == values.keys()
    for row in rows:
        shape = row["metric"]["shape"]
        expected = [(origin + i, v) for i, v in enumerate(values[shape]) if lo <= i <= hi and v is not STALE]
        assert len(row["values"]) == len(expected), shape
        for (ts, text), (when, want) in zip(row["values"], expected):
            assert ts == when, (shape, ts, when)
            actual = float(text)
            assert ((math.isnan(actual) and math.isnan(want)) or
                    struct.pack("<d", actual) == struct.pack("<d", want)), (shape, ts, text, want)


def wide_scrapes(base, origin, writer):
    # The first scrape needs at least 2048 new IDs to exercise variation.
    # The second can use wal_gather. Leave a partial chunk in both paths and
    # keep the WAL active so that the other mode must replay it.
    expected = {str(i): [] for i in range(N)}
    for delta, (width, offset) in enumerate(((5, 1), (6, 0))):
        when = origin + delta
        body = bytearray()
        mask = (1 << (8 * width)) - 1
        for i, (key, points) in enumerate(expected.items()):
            v = number(0x3ff0000000000000 ^ (((i * 0xb38a4a76f1c5) & mask) << (8 * offset)))
            points.append((when, v))
            if writer:
                body += series({"__name__": "zm_wide", "id": key}, [(when * 1000, v)])
        if writer:
            assert write(base, bytes(body))[0] == 204
    rows = query(base, "zm_wide[2s]", origin + 1)
    assert len(rows) == len(expected)
    for row in rows:
        actual = [(ts, float(v)) for ts, v in row["values"]]
        assert actual == expected.pop(row["metric"]["id"]), row
    assert not expected


def exercise(binary, enabled):
    values = fixture()
    origin = int(time.time()) - N - 10
    addr = f"127.0.0.1:{port()}"
    base = "http://" + addr
    with tempfile.TemporaryDirectory(prefix="zm-columns-") as tmp:
        cmd = [binary, "--config", tenancy.local(tmp), "--http-addr", addr, "--grpc-addr", "127.0.0.1:0", "--data-dir", str(Path(tmp)/"db")]
        for writer in (True, False):
            native = writer == enabled
            with process(cmd + ([] if native else ["--no-zerolang"]), Path(tmp)/"server.log") as p:
                wait_ready(p, base)
                if writer:
                    for shape, data in values.items():
                        key = {"__name__": "zm_column", "shape": shape, "source": "x"*61}
                        samples = [((origin+i)*1000, v) for i, v in enumerate(data)]
                        assert write(base, series(key, samples))[0] == 204
                    assert http(base + "/api/v1/admin/tsdb/checkpoint", b"")[0] == 200
                wide_scrapes(base, origin + N, writer)
                check(base, values, origin, 0, N-1)
                check(base, values, origin, 83, 602)
                check(base, values, origin, 2044, 2050)
                status, _, metrics = http(base + "/metrics")
                assert status == 200
                counters = {line.split('"')[1]: int(line.split()[-1]) for line in metrics.decode().splitlines()
                            if line.startswith("zerometrics_zerolang_calls_total{")}
                if counters:
                    print("writer" if writer else "reader", "enabled", native, counters)
                    if not native:
                        assert not any(counters.values())
                    else:
                        required = {"expand", "ascii", "inversions"}
                        if writer:
                            required.update(("affine", "variation", "first_stale"))
                        if expect_byte_shuffle():
                            required.add("unpack")
                            if writer:
                                required.update(("pack", "pack_wide"))
                        assert all(counters[k] for k in required), counters
                if writer:
                    p.kill()
                    p.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="zerometrics")
    args = parser.parse_args()
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("Run in OrbStack Linux")
    for mode in (True, False):
        exercise(args.binary, mode)
    print("Cross-mode checkpoint, WAL, non-aligned range, stale marker and float round-trip passed")
