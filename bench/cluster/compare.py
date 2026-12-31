"""Reconcile the two sender timelines and compare complete, audited mixed runs."""
import argparse
import json
from pathlib import Path

if __package__:
    from .check_tiered import check, check_loads
    from .durability import flush_interval, reference_drained
else:
    from check_tiered import check, check_loads
    from durability import flush_interval, reference_drained


def verified_reference(path):
    r = json.loads(path.read_bytes())
    check_loads(path, r)
    assert r["write_mode"] == "asynchronous"
    assert r["copies"] == r["stores"] == 3 and flush_interval(r) == 1
    assert r["cold_pools"] == 5000 and r["cold_period"] == 2 and set(r["tenants"]) == {"101", "202"}
    assert reference_drained(r["trace"][-1], r["expected"])
    for n in range(3):
        name = f"store-{n}"
        args = r["cluster_commands"][name]
        assert "-inmemoryDataFlushInterval=1s" in args and "-dedup.minScrapeInterval=1ms" in args
        assert r["reopened_rows"][name] == r["expected"]
    for n in range(2):
        name = f"insert-{n}"
        write = r["cluster_commands"][name]
        read = r["cluster_commands"][f"select-{n}"]
        assert {"-replicationFactor=3", "-disableRerouting", "-disableReroutingOnUnavailable"} <= set(write)
        assert {"-replicationFactor=3", "-search.denyPartialResponse", "-search.latencyOffset=0s",
                "-dedup.minScrapeInterval=1ms"} <= set(read)
    assert r["crash_after_window_s"] >= r["on_disk_after_window_s"]+2 and r["recovery_seconds"] > 0
    assert r["on_disk_after_window_s"] >= r["replicated_after_window_s"]
    return r


def compare(candidate, reference):
    z = check(candidate, quiet=True)
    v = verified_reference(reference)
    assert z["write_mode"] == "async" and z["wal"] == "async", "matched comparison requires asynchronous admission"
    # Legacy runs used the test fixture's runtime defaults. Never pair one
    # with a run that explicitly set the worker count for every process.
    assert z.get("runtime_workers") == v.get("runtime_workers"), "different runtime parallelism"
    assert z.get("cpu_ids") == v.get("cpu_ids"), "different CPU affinity"
    assert z.get("completion_poll_ms") == v.get("completion_poll_ms"), "different completion monitors"
    first, second = sorted((z, v), key=lambda r: r["trace"][0]["unix_ms"])
    assert first["trace"][-1]["unix_ms"] < second["trace"][0]["unix_ms"], "overlapping cluster workloads"
    for field in ("sender_sha256", "filesystem", "host", "resource_limits", "process_cpus", "copies", "stores", "inserts",
                  "selects", "active_series", "offered", "duration", "warm", "workers", "batch", "panels",
                  "cold_period", "cold_pools", "expected"):
        assert z[field] == v[field], (field, z[field], v[field])
    assert all(t["policy"]["raw_storage"]["type"] == "object" for t in z["tenants"])
    assert z["resources"]["query_concurrency"] == 64
    for n in range(2):
        assert "-search.maxConcurrentRequests=64" in v["cluster_commands"][f"select-{n}"]
    raw = z.get("split_history", False)
    assert raw == v.get("split_history", False), "different history preparation"
    seed_rate = z["loads"]["101"].get("panel_seed_rate")
    assert all(load.get("panel_seed_rate") == seed_rate for run in (z,v) for load in run["loads"].values()), (
        "different panel prefill schedules")
    if raw:
        assert z.get("history_offsets_s") == v.get("history_offsets_s") == [0, 130, 250]
        def history(r):
            return [(p["tenant"], p["pool"], p["offset_s"], r["history_ends"].index(p["window_end"]))
                    for p in r["cold_probes"]]
        assert history(z) == history(v), "different scheduled history reads"
    # Both senders build panels on the same 30 s grid. The difference
    # between the first history cut and the panel clock must also agree,
    # even though the two trials are run sequentially on fresh volumes.
    def phase(r):
        return {t: r["history_ends"][0]+7200-load["start_ms"]//1000 for t,load in r["loads"].items()}
    assert phase(z) == phase(v), ("different history to panel spacing", phase(z), phase(v))
    # Keep diagnostic pairs reproducible, but don't count legacy runtime
    # defaults, asymmetric throttling or a late tail as a controlled run.
    target = dict(
        runtime_verified=z.get("runtime_workers") is not None,
        completion_poll_verified=z.get("completion_poll_ms") == 50,
        no_sample_rate_limit=z.get("sample_rate_limit_per_tenant", 10_000_000) is None,
        raw_history_and_paced_prefill=raw and seed_rate == 2_000_000,
        one_million_per_second=z["offered"] == 1_000_000,
        both_complete_in_window=all(r["confirmed_in_window"] == r["samples"] for r in (z, v)))
    # Polling gives an upper bound on the observed time to disk, not a
    # per-request durable latency. Both sides wait two more seconds to kill.
    def through_disk(run):
        return run["samples"] / (run["duration"] + run["on_disk_after_window_s"])

    def details(run):
        return dict(measured_start_ms=run["barrier"]["measured_start_ms"],
                    confirmed_in_window=run["confirmed_in_window"], trailing_acks=run["trailing_acks"],
                    with_tail_per_s=run["with_tail_per_second"], tail_seconds=run["tail_seconds"],
                    senders_finished_after_window_s=run.get("senders_finished_after_window_s"),
                    samples=run["samples"], expected_per_store=run["expected"],
                    recovery_s=run["recovery_seconds"], stability=run["stability"],
                    history_ready_s=run["recovery_seconds"] if run is v else run.get("history_ready_s"),
                    p99_ms={kind: run[kind]["p99_ms"] for kind in ("write", "query", "cold")},
                    p50_ms={kind: run[kind]["p50_ms"] for kind in ("write", "query", "cold")},
                    queries_in_window=run["queries_in_window"], history_queries=len(run["cold_probes"]),
                    reached_offered_in_window=run["confirmed_in_window"] == run["offered"]*run["duration"])

    return dict(
        zm_run=candidate.stem, vm_run=reference.stem,
        zm_sha256=z["binary_sha256"], vm_sha256=v["binary_sha256"], sender_sha256=z["sender_sha256"],
        resource_limits=z["resource_limits"], process_cpus=z["process_cpus"], filesystem=z["filesystem"],
        runtime_workers=z.get("runtime_workers"), cpu_ids=z.get("cpu_ids"),
        completion_poll_ms=z.get("completion_poll_ms", 2000),
        zm=details(z), vm=details(v), active_series=z["active_series"], duration=z["duration"],
        panel_clock_offset_s=phase(z), panel_seed_rate_per_tenant=seed_rate, workers=z["workers"], batch=z["batch"],
        offered=z["offered"], zm_in_window_ack_s=z["in_window_per_second"],
        vm_in_window_ack_s=v["in_window_per_second"],
        zm_over_vm_ack_ratio=z["in_window_per_second"]/v["in_window_per_second"],
        vm_over_zm_write_p99_ratio=v["write"]["p99_ms"]/z["write"]["p99_ms"],
        vm_over_zm_hot_query_p99_ratio=v["query"]["p99_ms"]/z["query"]["p99_ms"],
        history_query="last_over_time" if raw else "explicit last rollup vs last_over_time",
        zm_history_p99_ms=z["cold"]["p99_ms"], vm_local_last_over_time_p99_ms=v["cold"]["p99_ms"],
        vm_over_zm_history_p99_ratio=v["cold"]["p99_ms"]/z["cold"]["p99_ms"] if raw else None,
        zm_over_vm_with_tail_ratio=z["with_tail_per_second"]/v["with_tail_per_second"],
        zm_through_disk_per_s=through_disk(z), vm_through_disk_per_s=through_disk(v),
        zm_over_vm_through_disk_ratio=through_disk(z)/through_disk(v),
        zm_replicated_s=z["replicated_after_window_s"], vm_replicated_s=v["replicated_after_window_s"],
        zm_observed_on_disk_s=z["on_disk_after_window_s"], vm_observed_on_disk_s=v["on_disk_after_window_s"],
        acknowledgement="asynchronous ingress", replication_factor=3, flush_interval_s=1,
        zm_sample_rate_limit_per_tenant=z.get("sample_rate_limit_per_tenant", 10_000_000),
        identical_history_medium=False, same_raw_history_expression=raw,
        samples_per_store_after_restart=z["expected"],
        series_checked_after_restart=sum(a["series_checked"] for a in z["audit"].values()),
        zm_all_confirmed_by_deadline=z["confirmed_in_window"] == z["samples"],
        vm_all_confirmed_by_deadline=v["confirmed_in_window"] == v["samples"],
        fixed_load_checks=target, fixed_load_passed=all(target.values()),
        durable_at_ack=False, maximum_throughput_established=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("--require-target", action="store_true",
                        help="require matched settings and 300 million confirmations per side within 300 seconds")
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with assertions enabled")
    result = compare(args.candidate, args.reference)
    if args.require_target and not result["fixed_load_passed"]:
        failed = [name for name, ok in result["fixed_load_checks"].items() if not ok]
        parser.error("fixed load requirements not met: " + ", ".join(failed))
    print(json.dumps(result, indent=2))
