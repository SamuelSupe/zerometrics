#!/usr/bin/env python3
"""Compare complete, paired query trials. Never reward late, wrong or missing answers."""
import argparse
import access
import json
from pathlib import Path

from report import other_cpu, usage

PROFILES = {"range": 1200, "high": 360, "mixed": 1200, "dashboard": 1500}
DURATIONS = (300, 600)  # Retain replay of older evidence, never mix lengths.
COUNTERS = 10_000_000
RAW_POINTS = 235_000_000


def read(path):
    return json.loads(path.read_text())


def require(ok, message):
    if not ok:
        raise ValueError(message)


def validate_reader(r, profile):
    q = r["query"]
    by_kind = r["by_kind"]
    n = r["completed_in_window"]
    duration = r["duration"]
    require(duration in DURATIONS and duration - .01 <= r["elapsed"] <= duration + 30,
            "need an exact five or ten minute trial and a complete drain")
    cases = 5 * duration if profile == "dashboard" else PROFILES[profile]
    require(r["profile"] == profile and r["panels"] == 50
            and r["cases"] == cases and r["workers"] == (50 if profile == "dashboard" else 8),
            "unexpected workload")
    require(q["failures"] == 0 and q["attempts"] == n + r["after_end"]
            and n >= r["cases"] and abs(r["qps"] - n/duration) < 1e-8
            and len(r["per_minute"]) == duration // 60 and min(r["per_minute"]) > 0
            and sum(r["per_minute"]) == n, "incorrect, incomplete or short query run")
    require(r["check_wait_ms"] <= 600 and r["validated_encodings"] >= r["cases"]
            and r["unique_urls"] == (cases // 3 if profile == "dashboard" else r["cases"]),
            "excess validator backpressure or unchecked cases")
    require(0 < q["p50_ms"] <= q["p95_ms"] <= q["p99_ms"] <= q["max_ms"],
            "invalid query timing")
    kinds = {"min_over_time", "max_over_time", "sum_over_time", "count_over_time", "rate"}
    if profile == "high":
        kinds.add("gauge")
    if profile in ("range", "mixed"):
        kinds.add("count_1h")
    counts = [k["attempts"] for k in by_kind.values()]
    require(set(by_kind) == kinds and sum(counts) == q["attempts"] and max(counts)-min(counts) <= 1
            and not any(k["failures"] for k in by_kind.values()), "unbalanced query mix")
    if profile == "dashboard":
        require(n == cases and not r["after_end"] and q["p99_ms"] <= 2000, "dashboard SLO missed")
        require(r["new_window"]["attempts"] == cases // 3 and r["same_window"]["attempts"] == 2 * cases // 3,
                "wrong mix of refreshed and repeated windows")


def validate_writes(r, w, rec):
    duration = r["duration"]
    require(abs(w["measured_start_ms"] - r["start_ms"]) <= 1 and w["start_ms"] == r["origin_ms"]
            and w["duration"] == duration and duration in DURATIONS and w["warm"] == 0 and w["continued_counter"]
            and w["workers"] == 32 and w["offered"] == 1_000_000 and w["series"] == COUNTERS
            and w["batch"] == 2000 and w["varied"], "unmatched write load or clocks")
    require(not w["stopped"] and w["write"]["failures"] == 0 and w["samples"] == duration * 1_000_000
            and w["ack_including_warm"] == w["issued_including_warm"] == w["samples"]
            and duration - .1 <= w["elapsed"] <= duration + 1 and w["write"]["queue_max_ms"] < 5000,
            "invalid write throughput, failures or unbounded writer queue")
    a = rec["audit"]
    require(rec["drain"]["drained"] and rec["restart_s"] > 0
            and a["pools"] == a["total_pools"] == 10000 and a["bad_pools"] == 0
            and a["expected_points"] == a["observed_points"] == 132_500_000 + w["samples"]
            and a["series_matching"] == a["series_checked"] == COUNTERS
            and a["missing"] == a["extra"] == 0, "incomplete restart audit")


def trial(path, engine, profile, audit, control=False):
    cmd = read(path/"commands.json")
    r = read(path/"reader.json")
    rec = read(path/"recovery.json")
    require(cmd["target"] == engine and cmd["profile"] == profile and cmd["arch"] == "aarch64"
            and cmd["seconds"] == r["duration"], "unexpected trial")
    validate_reader(r, profile)
    seed = cmd["fixture"]
    require(cmd["origin_ms"] == seed["origin_ms"] == audit["origin_ms"] == r["origin_ms"]
            and seed["target"] == engine and seed["points"] == audit["samples_checked"] == RAW_POINTS
            and seed["counter_series"] == cmd["series"] == COUNTERS
            and seed["gauge_series"] == 50_000 and audit["series_checked"] == 10_050_000
            and seed["interval_ms"] == 2000 and seed["panel_history"] == 2250
            and seed["generator_sha256"] == cmd["generator_sha256"], "different fixture or raw input audit")
    server = cmd["server"]
    cached = profile == "dashboard"
    flags = server[server.index("StandardError=inherit")+2:]
    if engine == "vm":
        expected = ["-search.maxConcurrentRequests=8", "-search.latencyOffset=0s", "-inmemoryDataFlushInterval=1s"]
        require("v1.159.0-" in cmd["version"] and flags[0].startswith("-storageDataPath=")
                and flags[1].startswith("-httpListenAddr=127.0.0.1:")
                and flags[2:] == expected + ([] if cached else ["-search.disableCache"]), "VM settings")
    else:
        expected = ["--grpc-addr", "127.0.0.1:0", "--expected-series", "10050000",
                    "--wal", "async"]
        if "--config" in flags:
            flags = access.standard_flags(flags, cmd.get("tenant_settings"), "48h")
        else:
            expected.extend(["--backfill-window", "48h"])
        if not cached:
            expected.append("--no-query-cache")
        if control:
            require(flags[-1] in ("--no-zerolang", "--no-batch-queries"), "unknown control")
            expected.append(flags[-1])
        require(flags[0] == "--data-dir" and flags[2] == "--http-addr"
                and flags[3].startswith("127.0.0.1:") and flags[4:] == expected, "ZeroMetrics settings")
    samples = [json.loads(line) for line in (path/"samples.jsonl").read_text().splitlines()]
    start, last = samples[0], samples[-1]
    duration = r["duration"]
    require(start["time"] <= r["start_ms"]/1000 <= start["time"]+5
            and last["time"] >= r["start_ms"]/1000+duration-.02 and len(samples) >= duration//4,
            "missing resource observations")
    services = {"resources": (8, 16), "reader": (4, 6)}
    if profile == "mixed":
        services["writer"] = (4, 6)
    for name, (cpu, mem) in services.items():
        stats = [s[name] for s in samples if s.get(name)]
        require(len(stats) >= duration//4 and all(s["cpu_max"] == f"{cpu*100000} 100000"
                and int(s["memory_max"]) == mem*2**30 and s["swap"] == 0 for s in stats),
                f"wrong or missing cgroup limits on {name}")
    require(max(b["time"]-a["time"] for a, b in zip(samples, samples[1:])) < 15,
            "gap in resource samples")
    cpu = (last["resources"]["cpu_us"]-start["resources"]["cpu_us"])/1e6
    anon = max(s["resources"]["anon"] for s in samples)
    generators = set(services) - {"resources"}
    paired = [dict(s, generator=dict(cpu_us=sum(s[k]["cpu_us"] for k in generators)))
              for s in samples if all(s.get(k) for k in generators)]
    def change(name):
        key = "zerometrics_" + name
        return int(last[key]-start[key])
    q = r["query"]
    out = dict(engine=engine, profile=profile, version=cmd["version"], sha256=cmd["server_sha256"],
               generator=cmd["generator_sha256"], origin_ms=cmd["origin_ms"], schedule=r["schedule_sha256"],
               start_ms=r["start_ms"], duration=duration, completed=r["completed_in_window"], after_end=r["after_end"],
               qps=r["qps"], p50=q["p50_ms"], p95=q["p95_ms"], p99=q["p99_ms"], errors=q["failures"],
               per_minute=r["per_minute"], by_kind=r["by_kind"], check_wait_ms=r["check_wait_ms"],
               cpu={key: usage(samples, key)["cpu_mean"] for key in services},
               other_guest_cpus_estimated=other_cpu(paired, cmd["cpus"]),
               cpu_seconds=round(cpu, 3), peak_anon_mib=round(anon/2**20, 1),
               peak_cgroup_mib=round(max(s["resources"]["peak"] for s in samples)/2**20, 1))
    if engine == "zm":
        require(change("query_errors_total") == 0 and change("queries_total") == q["attempts"]
                and last["zerometrics_zerolang_enabled"] == int("--no-zerolang" not in server),
                "server and load generator disagree")
        out.update(batch=change("batch_queries_total"), fallback=change("batch_fallbacks_total"),
                   hits=change("range_cache_hits_total"), shifts=change("range_cache_shift_hits_total"),
                   block_hits=change("query_block_hits_total"), block_misses=change("query_block_misses_total"))
        if not cached:
            require(out["hits"] == out["shifts"] == 0, "result cache used on an uncached run")
    if profile == "mixed":
        w = read(path/"writer.json")
        validate_writes(r, w, rec)
        out.update(write_p99=w["write"]["p99_ms"], ack_rate=w["ack_per_sec"],
                   write_max_lag=w["write"]["queue_max_ms"], drain_s=rec["drain"]["seconds"],
                   checked_counters=rec["audit"]["series_checked"], checked_counter_points=rec["audit"]["observed_points"])
    if profile == "dashboard":
        out.update(new_window=r["new_window"], same_window=r["same_window"])
    return out


def compare(a, b):
    """a is the measured engine, b the baseline."""
    for key in ("profile", "schedule", "origin_ms", "generator", "duration"):
        require(a[key] == b[key], "mismatched " + key)
    require(abs(a["start_ms"] - b["start_ms"]) >= a["duration"] * 1000, "overlapping database trials")
    return dict(qps_ratio=a["qps"]/b["qps"], p99_ratio=b["p99"]/a["p99"])


def validate_suite(paths):
    """Pairwise comparisons alone do not detect reused runs or changed hosts."""
    starts = []
    environment, fixtures = set(), {}
    for path in paths:
        cmd = read(path/"commands.json")
        reader = read(path/"reader.json")
        require(reader["duration"] == cmd["seconds"] and cmd["seconds"] in DURATIONS, "unexpected duration")
        starts.append(reader["start_ms"])
        environment.add(tuple(cmd[k] for k in ("cpus", "arch", "kernel", "mount", "origin_ms", "generator_sha256", "seconds")))
        seed = cmd["fixture"]
        require(seed == fixtures.setdefault(cmd["target"], seed)
                and seed["server_sha256"] == cmd["server_sha256"], "database build or fixture changed")
    require(len(environment) == 1, "different environment or generator across trials")
    starts.sort()
    require(all(b-a >= cmd["seconds"] * 1000 for a, b in zip(starts, starts[1:])), "reused or overlapping trials")


def summary(rows):
    zm, vm = ([s[engine] for s in rows] for engine in ("zm", "vm"))
    require(len(rows) >= 2 and {a["start_ms"] < b["start_ms"] for a, b in zip(zm, vm)} == {False, True},
            "need at least two pairs in opposite orders")
    for series in (zm, vm):
        for key in ("profile", "sha256", "generator", "origin_ms", "schedule", "duration"):
            require(len({r[key] for r in series}) == 1, "different " + key + " across repetitions")
    qps = min(s["qps"] for s in zm) / max(s["qps"] for s in vm)
    p99 = min(s["p99"] for s in vm) / max(s["p99"] for s in zm)
    score = p99 if zm[0]["profile"] == "dashboard" else qps
    result = dict(worst_qps_ratio=qps, worst_p99_ratio=p99, score=score, passed=score > 2, pairs=rows)
    if zm[0]["profile"] == "dashboard":
        for kind in ("new_window", "same_window"):
            result[kind+"_p99_ratio"] = min(s[kind]["p99_ms"] for s in vm) / max(s[kind]["p99_ms"] for s in zm)
    else:
        result["worst_minute_qps_ratio"] = min(min(s["per_minute"]) for s in zm) / max(max(s["per_minute"]) for s in vm)
    return result


def controls(paths, baseline, audit):
    groups = {}
    for path in paths:
        ctrl = trial(path, "zm", baseline[0]["profile"], audit, control=True)
        require(ctrl["sha256"] == baseline[0]["sha256"], "control must use the measured binary")
        for ref in baseline:
            compare(ref, ctrl)
        flag = read(path/"commands.json")["server"][-1]
        if flag == "--no-batch-queries":
            require(ctrl["batch"] == 0, "batch evaluator active in control")
        else:
            require(ctrl["batch"] > 0, "missing batch executions")
        groups.setdefault(flag, []).append(ctrl)
    out = {}
    for flag, runs in groups.items():
        out[flag] = dict(runs=runs,
                         qps_ratio_min=min(s["qps"] for s in baseline)/max(s["qps"] for s in runs),
                         qps_ratio_max=max(s["qps"] for s in baseline)/min(s["qps"] for s in runs))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("directory", type=Path)
    p.add_argument("--rounds", nargs="+", default=["a", "b"])
    p.add_argument("--profiles", nargs="+", choices=PROFILES, default=list(PROFILES))
    p.add_argument("--fixture", default="input")
    p.add_argument("--control", type=Path, action="append", default=[],
                   help="additional trial of a reported profile with one execution switch disabled")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    result = {}
    trials = []
    by_profile = {}
    for path in args.control:
        profile = read(path/"commands.json")["profile"]
        require(profile in args.profiles, "control without a scored profile")
        by_profile.setdefault(profile, []).append(path)
    for profile in args.profiles:
        rows = []
        for run in args.rounds:
            row = {}
            for engine in ("zm", "vm"):
                base = args.directory/f"{args.fixture}-audit-{engine}"
                audit = read(base/"audit.json")
                path = args.directory/f"{run}-{profile}-{engine}"
                trials.append(path)
                audited = read(base/"commands.json")
                require(audited["fixture"] == read(path/"commands.json")["fixture"]
                        and audited["fixture"]["server_sha256"] == audited["server_sha256"]
                        and audited["fixture"]["generator_sha256"] == audited["generator_sha256"],
                        "audit belongs to another fixture")
                row[engine] = trial(path, engine, profile, audit)
            row.update(compare(row["zm"], row["vm"]))
            rows.append(row)
        s = result[profile] = summary(rows)
        s["by_kind_p99_ratio"] = {
            kind: min(r["vm"]["by_kind"][kind]["p99_ms"] for r in rows)
                  / max(r["zm"]["by_kind"][kind]["p99_ms"] for r in rows)
            for kind in sorted(rows[0]["zm"]["by_kind"])}
        if profile in by_profile:
            s["controls"] = controls(by_profile[profile], [r["zm"] for r in rows],
                                     read(args.directory/f"{args.fixture}-audit-zm"/"audit.json"))
            trials.extend(by_profile[profile])
        print(profile, "QPS", round(s["worst_qps_ratio"], 3), "P99", round(s["worst_p99_ratio"], 3), s["passed"])
    validate_suite(trials)
    if args.out:
        args.out.write_text(json.dumps(result, indent=2)+"\n")
    if not all(s["passed"] for s in result.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
