import copy
import json
from pathlib import Path
import tempfile
import unittest

from query_report import compare, summary, validate_reader, validate_suite, validate_writes


class QueryEvidenceTests(unittest.TestCase):
    def test_reject_cross_pair_overlap_or_changed_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp)/str(i) for i in range(4)]
            for i, path in enumerate(paths):
                path.mkdir()
                target = ("vm", "zm", "zm", "vm")[i]
                cmd = dict(cpus=18, arch="aarch64", kernel="linux", mount="bench", seconds=300,
                           target=target, origin_ms=0, generator_sha256="g", server_sha256=target,
                           fixture=dict(server_sha256=target))
                (path/"commands.json").write_text(json.dumps(cmd))
                (path/"reader.json").write_text(json.dumps(dict(start_ms=i*305000, duration=300)))
            validate_suite(paths)
            with self.assertRaises(ValueError):
                validate_suite(paths + [paths[1]])
            (paths[-1]/"commands.json").write_text(json.dumps(dict(cmd, seconds=600)))
            with self.assertRaises(ValueError):
                validate_suite(paths)
            (paths[-1]/"commands.json").write_text(json.dumps(dict(cmd, mount="another-disk")))
            with self.assertRaises(ValueError):
                validate_suite(paths)

    def test_only_verified_in_window_completions_are_credited(self):
        kinds = ["min_over_time", "max_over_time", "count_over_time", "sum_over_time", "gauge", "rate"]
        r = dict(profile="high", duration=600, elapsed=600.3, panels=50, cases=360, workers=8, unique_urls=360,
                 completed_in_window=6000, per_minute=[600]*10, after_end=6, qps=10,
                 query=dict(attempts=6006, failures=0, p50_ms=3, p95_ms=8, p99_ms=15, max_ms=90),
                 by_kind={k: dict(attempts=1001, failures=0) for k in kinds},
                 validated_encodings=360, check_wait_ms=0)
        validate_reader(r, "high")
        validate_reader(dict(r, duration=300, elapsed=300.3, per_minute=[1200]*5, qps=20), "high")
        for changes in [dict(qps=6006/600), dict(duration=590), dict(check_wait_ms=9000),
                        dict(validated_encodings=359), dict(per_minute=[6000]+[0]*9)]:
            with self.assertRaises(ValueError):
                validate_reader({**r, **changes}, "high")
        r["by_kind"]["gauge"]["failures"] = 1
        with self.assertRaises(ValueError):
            validate_reader(r, "high")

    def test_dashboard_five_minutes_requires_exact_new_and_repeated_windows(self):
        kinds = ("min_over_time", "max_over_time", "count_over_time", "sum_over_time", "rate")
        r = dict(profile="dashboard", duration=300, elapsed=300.01, panels=50, workers=50, cases=1500,
                 unique_urls=500, completed_in_window=1500, after_end=0, per_minute=[300]*5, qps=5.,
                 check_wait_ms=0, validated_encodings=1500, new_window=dict(attempts=500),
                 same_window=dict(attempts=1000), by_kind={k: dict(attempts=300, failures=0) for k in kinds},
                 query=dict(attempts=1500, failures=0, p50_ms=4, p95_ms=24, p99_ms=100, max_ms=300))
        validate_reader(r, "dashboard")
        for change in [dict(unique_urls=501), dict(elapsed=299.5), dict(new_window=dict(attempts=501)),
                       dict(per_minute=[300]*4+[299]), dict(validated_encodings=1499)]:
            with self.assertRaises(ValueError):
                validate_reader(dict(r, **change), "dashboard")

    def test_restarted_counters_and_identical_clocks_are_required(self):
        r = dict(start_ms=1000, origin_ms=0, duration=600)
        w = dict(measured_start_ms=1000, start_ms=0, duration=600, warm=0, continued_counter=True,
                 workers=32, offered=1_000_000, series=10_000_000, batch=2000, varied=True, stopped=False,
                 write=dict(failures=0, queue_max_ms=20), samples=600_000_000, elapsed=600.1,
                 ack_including_warm=600_000_000, issued_including_warm=600_000_000)
        rec = dict(drain=dict(drained=True), restart_s=4, audit=dict(pools=10000, total_pools=10000,
                   bad_pools=0, expected_points=732_500_000, observed_points=732_500_000,
                   series_matching=10_000_000, series_checked=10_000_000, missing=0, extra=0))
        validate_writes(r, w, rec)
        r5 = dict(r, duration=300)
        w5 = dict(w, duration=300, elapsed=300.2, samples=300_000_000,
                  ack_including_warm=300_000_000, issued_including_warm=300_000_000)
        validate_writes(r5, w5, dict(rec, audit=dict(rec["audit"], expected_points=432_500_000,
                                                       observed_points=432_500_000)))
        with self.assertRaises(ValueError):
            validate_writes(r5, w5, rec)
        with self.assertRaises(ValueError):
            validate_writes(r, dict(w, measured_start_ms=2000), rec)
        rec["audit"].update(missing=1, extra=1)
        with self.assertRaises(ValueError):
            validate_writes(r, w, rec)

    def test_equal_to_twice_does_not_pass_even_if_another_run_is_faster(self):
        a = dict(profile="range", sha256="z", generator="g", origin_ms=0, start_ms=1, duration=600,
                 schedule="s", qps=200., p99=15., per_minute=[12000]*10)
        b = dict(a, sha256="v", qps=100., p99=35., start_ms=700001, per_minute=[6000]*10)
        rows = [dict(zm=a, vm=b), dict(zm=dict(a, qps=301., start_ms=2100001),
                                       vm=dict(b, qps=87., start_ms=1400001))]
        self.assertEqual(compare(a, b)["qps_ratio"], 2.)
        with self.assertRaises(ValueError):
            compare(a, dict(b, duration=300))
        self.assertFalse(summary(rows)["passed"])
        with self.assertRaises(ValueError):
            compare(a, dict(b, schedule="different"))
        with self.assertRaises(ValueError):
            summary([rows[0], copy.deepcopy(rows[0])])
        for pair in rows:
            for item in pair.values():
                item["profile"] = "dashboard"
                item["qps"] = 5.
                item["new_window"] = {"p99_ms": item["p99"]}
                item["same_window"] = {"p99_ms": 1.}
        self.assertTrue(summary(rows)["passed"])
