"""Cross-check a completed five-minute report against its original sender timelines."""
import json
import math
from pathlib import Path
import sys


def p99(values):
    return sorted(values)[math.ceil(.99 * len(values)) - 1]


def check(path):
    report = json.loads(path.read_bytes())
    sent = json.loads(path.with_suffix(".sender.json").read_bytes())
    rate = report["offered"]
    series = report["active_series"]
    assert (series, rate) in {(10_000_000, 1_000_000), (10_200_000, 1_020_000)}
    assert report["write_mode"] == "all" and report["copies"] == 3 and report["wal"] == "sync" and report["indexed_log"]
    assert sent["offered"] == rate and sent["series"] == series
    assert sent["fixed_window"] and sent["dense"] and sent["varied"] and not sent["stopped"]
    assert sent["duration"] == 300 and sent["warm"] == 10 and sent["batch"] == 2000
    assert sent["samples"] == rate * 300 and sent["unsent"] == 0
    assert sent["ack_including_warm"] == sent["issued_including_warm"] == rate * 310
    assert sent["panels"] == 50 and sent["panel_seed"] == 405 and sent["query_period_ms"] == 10_000
    assert sent["queries_in_window"] == 1500
    assert 0 <= sent["confirmed_in_window"] <= sent["samples"]
    assert report["trailing_acks"] == sent["samples"] - sent["confirmed_in_window"]
    assert math.isclose(report["in_window_per_second"], sent["confirmed_in_window"] / 300)
    assert math.isclose(sent["ack_per_sec"], sent["samples"] / sent["elapsed"])
    if rate > 1_000_000:
        assert min(report["in_window_per_second"], sent["ack_per_sec"]) > 1_000_000

    for kind, count, limit in (("write", rate * 300 // 2000, 100), ("query", 1500, 2000)):
        timeline = sent.pop(kind + "_latency_us")
        assert sent[kind]["attempts"] == len(timeline) == count
        assert sent[kind]["failures"] == 0 and min(timeline) > 0
        ordered = sorted(timeline)
        for p in (50, 95, 99):
            assert ordered[math.ceil(p * count / 100) - 1] / 1000 == sent[kind][f"p{p}_ms"]
        assert sent[kind]["p99_ms"] <= limit and ordered[-1] / 1000 == sent[kind]["max_ms"]
        if report["additional_stores"]:
            def interval(start, end):
                during = [us for i, us in enumerate(timeline)
                          if start <= (i * 2_000_000 / rate if kind == "write" else i // 50 * 10_000) < end]
                if not during:
                    return {"count": 0}
                return {"count": len(during), "p99_ms": p99(during)/1000, "max_ms": max(during)/1000}

            during = interval(*report["move_interval_ms"])
            assert during["count"] and report["during_moves"][kind] == during
            if "move_phases" in report:
                moves = report["moves"]
                origin = sent["measured_start_ms"]
                phases = {"expansion": moves[:3], "shrink": moves[3:]}
                phases.update((m["task"], [m]) for m in moves)
                assert phases.keys() == report["move_phases"].keys()
                for phase, steps in phases.items():
                    assert report["move_phases"][phase][kind] == interval(
                        steps[0]["started_ms"] - origin, steps[-1]["finished_ms"] - origin)
    assert sent == report["load"]
    queries = 1500
    if report["additional_stores"]:
        moves = report["moves"]
        start = sent["measured_start_ms"]
        assert report["stores"] == report["additional_stores"] == 3
        assert [m["operation"] for m in moves] == ["add"]*3+["drain"]*3
        assert all(m["started_ms"] <= m["finished_ms"] for m in moves)
        assert all(a["finished_ms"] <= b["started_ms"] for a, b in zip(moves, moves[1:]))
        assert moves[0]["started_ms"] >= start
        added = [m["node"] for m in moves[:3]]
        assert len(set(added)) == 3 and added == [m["node"] for m in moves[3:]]
        assert moves[-1]["finished_ms"] <= report["stores_removed_ms"] < start + 300_000
        assert [moves[0]["started_ms"] - start, moves[-1]["finished_ms"] - start] == report["move_interval_ms"]
        if "move_probes" in report:
            probes = report["move_probes"]
            rows = probes["timeline"]
            queries += len(rows)
            assert len(rows) == probes["count"] and probes["errors"] == probes["http_503"] == 0
            assert all(r["status"] == 200 and "error" not in r for r in rows)
            assert probes["interval_ms"] == 50
            assert all(b["scheduled_ms"] - a["scheduled_ms"] == 50 and b["node"] != a["node"]
                       for a, b in zip(rows, rows[1:]))
            assert p99([r["ms"] for r in rows]) == probes["p99_ms"] <= 2000
            assert max(r["ms"] for r in rows) == probes["max_ms"]
            assert all(any(m["started_ms"] <= r["scheduled_ms"] < m["finished_ms"] for r in rows) for m in moves)
            assert rows[-1]["scheduled_ms"] >= report["stores_removed_ms"]

    expected = series + 50_000 * 405 + rate * 310
    last = report["trace"][-1]
    assert last["queries_total"] == queries and last["samples_inserted_total"] == expected
    assert all(last[k] == 0 for k in ("write_queue_bytes", "shards_under_replicated",
                                      "query_errors_total", "incomplete_queries_total", "rejected_total",
                                      "duplicates_total", "shards_unavailable"))
    for delta, name in enumerate(("drain", "recovered_drain")):
        rows = report[name][-2:]
        assert len(rows) == 2
        for row in rows:
            assert not row["mismatched_slots"]
            assert row["series_per_store"] == [series + delta] * 3
            assert row["points_per_store"] == [expected + delta] * 3
    assert report["placement_restored"] and 0 < report["old_read_seconds"] <= report["recovery_seconds"] <= 60
    assert report["audit"]["series_checked"] == series
    assert report["audit"]["samples_checked"] == report["expected"] == expected
    assert report["stage"] == "finished" and report["passed"] and all(report["checks"].values())
    print(f"{path.name} OK  {series:,} series  {sent['samples']:,} ACK  {queries:,} reads  {expected:,} recovered")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) < 2:
        raise SystemExit("usage: python3 check_scale.py REPORT.json [REPORT.json ...] (assertions required)")
    for filename in sys.argv[1:]:
        check(Path(filename))
