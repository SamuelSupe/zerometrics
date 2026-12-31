"""Measure gaps and rolling throughput from scheduled, not arrival-ordered, ACKs."""

from bisect import bisect_left
from itertools import pairwise

NS = 1_000_000_000


def slowest(acks, duration, window):
    """Smallest number of completed batches in any whole [start, start+window)."""
    if not 0 < window <= duration:
        raise ValueError("window outside the measured duration")
    # The count can only drop just after an ACK leaves the left edge.
    # Include the opening window and preserve simultaneous responses.
    right = bisect_left(acks, window)
    minimum, where = right, 0
    for left, t in enumerate(acks, 1):
        if t + window >= duration:
            break
        if left < len(acks) and acks[left] == t:
            continue
        while right < len(acks) and acks[right] <= t + window:
            right += 1
        if right - left < minimum:
            minimum, where = right - left, t + 1
    return minimum, where


def stability(loads):
    """Require full, successful timelines. Durations truncated to µs give estimates."""
    if not loads:
        raise ValueError("no tenant timelines")
    first = next(iter(loads.values()))
    batch, duration = first["batch"], first["duration"] * NS
    acks = []
    due = []
    for load in loads.values():
        if (batch <= 0 or load["batch"] != batch or load["duration"] * NS != duration
                or not load["fixed_window"] or load["offered"] % batch or load["unsent"]
                or load["write"]["failures"] or load["stopped"]):
            raise ValueError("inconsistent or failed workload")
        frequency = load["offered"] // batch
        times = load["write_latency_us"]
        if frequency <= 0 or len(times) != frequency * load["duration"] or min(times) <= 0:
            raise ValueError("missing timed writes")
        for i, elapsed in enumerate(times):
            start = i * NS // frequency
            due.append(start)
            acks.append(start + elapsed * 1000)
    acks.sort()
    due.sort()
    del acks[bisect_left(acks, duration):]
    # Count outstanding scheduled samples, including requests waiting for a
    # worker. At equal times apply completions before adding new scheduled work.
    complete = peak = 0
    for scheduled, t in enumerate(due, 1):
        while complete < len(acks) and acks[complete] <= t:
            complete += 1
        peak = max(peak, scheduled - complete)
    gap, begin = max(((b-a, a) for a, b in pairwise([0, *acks, duration])), key=lambda v: v[0])
    summary = dict(max_ack_gap_ms=round(gap/1e6, 3), gap_start_s=round(begin/NS, 6),
                   peak_scheduled_unacked=peak*batch)
    for seconds in (1, 10):
        count, start = slowest(acks, duration, seconds*NS)
        summary[f"min_rolling_{seconds}s_per_second"] = count*batch/seconds
        summary[f"min_rolling_{seconds}s_start_ns"] = start
    return summary
