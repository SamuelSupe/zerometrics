"""Check batch evaluation against the actual Prometheus server, including fallbacks."""
import argparse
import contextlib
import json
import math
import os
from pathlib import Path
import random
import struct
import tempfile
import time

from compat.compare import equal, query
from columns import STALE, number
import tenancy
from e2e import KERNEL_ARCH, expect_byte_shuffle, http, loopback_addrs, process, series, wait_ready, write


QUERY_LEAVES = {"minimum", "maximum", "sum_exact", "float_flags", "query_gather", "integer_check", "events"}
PACKED_LEAVES = {"packed_flags", "packed_reduce", "packed_bins"}


def query_leaves(calls):
    # A translated x86 binary can have different CPU features from Python.
    # Seeing the corresponding XOR decoder also implies shuffle support.
    if expect_byte_shuffle() or calls.get("unpack_values", 0):
        return QUERY_LEAVES | PACKED_LEAVES
    return QUERY_LEAVES


def check_float_samples(expr, ref, actual):
    # The corpus comparator tolerates rounding. These float-only windows must
    # round to identical binary64 samples even if JSON exponents differ.
    count = 0
    for a, b in zip(ref[1]["data"]["result"], actual[1]["data"]["result"], strict=True):
        left = a["values"] if "values" in a else [a["value"]]
        right = b["values"] if "values" in b else [b["value"]]
        for (t, x), (u, y) in zip(left, right, strict=True):
            if t != u or struct.pack(">d", float(x)) != struct.pack(">d", float(y)):
                raise AssertionError((expr, a["metric"], t, x, u, y))
            count += 1
    return count


def sample_set(origin):
    # Gaps at the front, middle and end force splits at both page boundaries.
    rng = random.Random(335094)
    for i in range(12):
        key = {"__name__": "zm_wave_total", "zone": "z" + str(i % 3),
               "instance": str(i), "rack": "r" + str(i % 4)}
        if i % 2:
            key["optional"] = "with"
        points = [(origin - 300_000, 1.)]
        for k in range(1031):
            if i >= 4 and (k % 29 == i or 516 <= k < 562):
                continue
            t = origin + k * 500 + (10_000 if k >= 510 else 0)
            if i > 6:
                t += rng.randrange(70)
            if i % 4 == 0:
                v = float(k % 173)
            elif i % 4 == 1:
                v = rng.randint(-500, 500) * (2. ** (k % 7))
            elif i % 4 == 2:
                v = float(k * (i + 1))
            else:
                v = (k % 71) / 17.
            points.append((t, v))
        yield key, points
    # Regular, three-byte XOR windows. A different phase per series forces
    # different reset locations even though the time grid is shared.
    for i in range(8):
        yield {"__name__": "zm_dense_total", "id": str(i), "zone": str(i % 2)}, [
            (origin + k * 250, float(16384 + (k * 151 + i * 937) % 16381))
            for k in range(2105)]
    for i, v in enumerate([1.e25, 1., -1.e25, 3.5, -0., 1.e-100]):
        yield {"__name__": "zm_step_values", "id": str(i)}, [
            (origin + k * 5000, v) for k in range(105) if i != 4 or k % 3]
    for name, vs in (
        ("signed", [-0., 0., -0., number(1), -number(1), 0., -0.]),
        ("special", [1., math.inf, -math.inf, 3., math.nan, STALE, 9.]),
        ("big", [1e308, 1e308, -1e308, 1e308, -1e308]),
        ("precision", [2.**53, 1., -2.**53, 1., 3., 0.25, 1e-200, -0.25]),
        ("gauge", [1., 2., 1., 4., 0., 5.]),
    ):
        yield {"__name__": "zm_" + name}, [(origin + k * 500, x) for k, x in enumerate(vs)]


def cases(origin):
    def cmd(expr, begin, end=None, step=0, **params):
        return dict(expr=expr, start=origin + begin, range=end is not None,
                    end=origin + (end or 0), step=step, ordered=False, params=params)

    funcs = ["rate", "increase", "delta", "resets", "changes", "count_over_time",
             "present_over_time", "last_over_time", "max_over_time", "min_over_time",
             "sum_over_time", "avg_over_time"]
    selectors = ['zm_wave_total', 'zm_wave_total{instance=~"[1-9]",zone!="z0"}',
                 'zm_wave_total{optional="",rack=~"r[23]"}']
    outer = ["sum by (zone)", "avg without (instance, optional, rack)", "count",
             "min by (__name__,rack)", "max by (zone,optional)", "group without (instance)"]
    for i, fn in enumerate(funcs):
        for j, window in enumerate(["500ms", "3107ms", "1m", "15m"]):
            sub = f"{fn}({selectors[(i+j) % len(selectors)]}[{window}])"
            yield cmd(sub, 260_001)
            yield cmd(sub, -507, 528_000, [15_000, 2701, 8999, 25_000][j])
            yield cmd(f"{outer[(i+j) % len(outer)]} ({sub})", -1100, 600_000, 4643)
        for name in ("signed", "special", "big", "precision", "gauge"):
            yield cmd(f"{fn}(zm_{name}[1500ms])", -250, 5300, 250)
    for op in outer:
        yield cmd(f"{op} (zm_wave_total)", -500, 550_000, 2993, lookback_delta="1s")
    for fn in funcs:
        sub = f"{fn}(zm_dense_total[97s])"
        yield cmd(sub, 517_250)
        yield cmd(f"sum by (zone) ({sub})", 105_000, 525_000, 15_000)
        yield cmd(f"avg ({sub})", -500, 540_000, 1577)
    for op in ("sum", "avg"):
        yield cmd(f"{op}(zm_step_values)", 0, 520_000, 5000, lookback_delta="1s")
        for fn in ("sum_over_time", "avg_over_time", "min_over_time", "max_over_time"):
            yield cmd(f"{op} by (zone) ({fn}(zm_dense_total[90s]))", 105_000, 525_000, 3750)
    # Exercise non-integer compensation and reset extrapolation on the same
    # input order as the embedded evaluator, including sub-second windows.
    for fn in ("sum_over_time", "avg_over_time", "increase", "rate"):
        for op in ("sum", "avg by (rack)"):
            yield cmd(f"{op} ({fn}(zm_wave_total[2149ms]))", 500, 530_500, 1799)
    expr = "sum by (zone) (rate(zm_wave_total[1m]))"
    for params in (dict(stats="all"), dict(limit=1), dict(lookback_delta="200ms")):
        yield cmd(expr, 0, 550_000, 21_000, **params)
    for expr in ("rate(zm_wave_total[1m] offset 1m)", "sum(zm_wave_total @ start())",
                 "sum(rate(zm_wave_total[1m])) + 1", "rate(zm_absent_total[1m])",
                 "sum(zm_wave_total{zone=~\"none\"})", "max_over_time(zm_wave_total[250ms])"):
        yield cmd(expr, 0, 530_000, 19_500)
    yield cmd("count(zm_wave_total)", 3000, 3000, 250)


def metrics(base):
    status, _, raw = http(base + "/metrics")
    assert status == 200
    return {s.split()[0]: int(s.split()[-1]) for s in raw.decode().splitlines()
            if s.startswith(("zerometrics_batch_", "zerometrics_query_block_", "zerometrics_window_cache_",
                             "zerometrics_window_input_only_rows_total", "zerometrics_window_folds_total",
                             "zerometrics_zerolang_calls_total"))}


def run(args, directory):
    path = Path(directory)
    (path / "prom.yaml").write_text("storage:\n  tsdb:\n    out_of_order_time_window: 2h\n")
    modes = [[], ["--no-zerolang"], ["--no-batch-queries"]]
    addresses = loopback_addrs(1 + 2 * len(modes))
    addrs, grpc = addresses[:1 + len(modes)], addresses[1 + len(modes):]
    servers = [[args.prometheus, "--config.file=" + str(path / "prom.yaml"),
                "--web.listen-address=" + addrs[0], "--web.enable-remote-write-receiver",
                "--storage.tsdb.path=" + str(path / "prom"), "--log.level=error"]]
    for i, flags in enumerate(modes, 1):
        servers.append([args.binary, "--config", tenancy.local(path), "--http-addr", addrs[i], "--grpc-addr", grpc[i-1],
                        "--data-dir", str(path / f"zm{i}"), "--no-query-cache"] + flags)
    urls = ["http://" + addr for addr in addrs]
    origin = (int(time.time()) - 950) * 1000
    with contextlib.ExitStack() as stack:
        for i, cmd in enumerate(servers):
            proc = stack.enter_context(process(cmd, path / f"{i}.log"))
            wait_ready(proc, urls[i])
        count = samples = 0

        def check(c):
            nonlocal count, samples
            ref, *actual = [query(u, c) for u in urls]
            # All three local modes use the same label and decimal encoders.
            # Require exact sample strings, including rounding and -0.
            if ref[0] != 200 or any(v != actual[0] for v in actual[1:]) or not equal(ref, actual[0]):
                if args.failure:
                    Path(args.failure).write_text(json.dumps([c, ref, *actual]))
                raise AssertionError((c, str(ref)[:300], str(actual[0])[:300]))
            samples += check_float_samples(c["expr"], ref, actual[0])
            count += 1

        def send(rows):
            raw = b"".join(series(labels, points) for labels, points in rows)
            for u in urls:
                status, _, body = write(u, raw)
                assert status == 204, (u, status, body)

        rows = list(sample_set(origin))
        send(rows)
        for t in [0, 10_000]:
            send([({"__name__": "zm_scrape", "host": str(i)}, [(origin + t, float(i + t))])
                  for i in range(211)])
        checks = list(cases(origin))
        for c in checks[::5]:
            check(c)
        for u in urls[1:]:
            assert http(u + "/api/v1/admin/tsdb/checkpoint", b"")[0] == 200
        for c in checks:
            check(c)
        # A late point changes overlapping windows despite already warm pages.
        send([(k, [(origin + 261_123, 8192.), (origin + 528_000, 16.)]) for k, _ in rows[:4]])
        affected = [c for c in checks if "zm_wave_total" in c["expr"] and c["range"]]
        for c in affected:
            check(c)
        for u in urls[1:]:
            assert http(u + "/api/v1/admin/tsdb/checkpoint", b"")[0] == 200
        for c in affected:
            check(c)
        for u, flags in zip(urls[1:], modes):
            m = metrics(u)
            print(json.dumps(dict(m, flags=flags), sort_keys=True))
            if "--no-batch-queries" in flags:
                assert m["zerometrics_batch_queries_total"] == 0
                continue
            assert m["zerometrics_batch_queries_total"] > count // 2
            assert m["zerometrics_batch_fallbacks_total"] > 0
            assert m["zerometrics_query_block_hits_total"] > 0
            calls = {k.split('"')[1]: v for k, v in m.items() if 'kernel="' in k}
            if calls and "--no-zerolang" in flags:
                assert not any(calls.values()), calls
            elif calls and KERNEL_ARCH in ("aarch64", "x86_64"):
                required = query_leaves(calls) | {"head_run", "fresh", "wal_gather", "column_gather", "accumulate"}
                assert all(calls[k] for k in required), calls
        print(samples, "float samples matched Prometheus timestamps and binary64 values")
        print(f"{count} PromQL cases matched Prometheus and agreed exactly across all three local modes")


if __name__ == "__main__":
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("Use local OrbStack")
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="zerometrics")
    parser.add_argument("--prometheus", default="prometheus")
    parser.add_argument("--failure")
    with tempfile.TemporaryDirectory(prefix="zm-batch-") as tmp:
        run(parser.parse_args(), tmp)
