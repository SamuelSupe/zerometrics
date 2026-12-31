#!/usr/bin/env python3
"""Correlate scheduled write latency with device and background activity."""
import argparse
from bisect import bisect_left
import json
from pathlib import Path
import struct


class Windows:
    def __init__(self, windows):
        self.starts = [a for a, _ in windows]
        self.stops = [b for _, b in windows]
        self.total = 0
        self.slow = 0

    def record(self, due, ack, slow):
        i = bisect_left(self.stops, due)
        if i < len(self.starts) and self.starts[i] <= ack:
            self.total += 1
            self.slow += int(slow)

    def stats(self, n, slow):
        return dict(overlap=self.slow, fraction=self.slow/slow if slow else None,
                    ordinary_fraction=(self.total-self.slow)/(n-slow) if n>slow else None,
                    interval_count=len(self.stops),
                    seconds=sum(b-a for a,b in zip(self.starts, self.stops)))


def investigate(root):
    r = json.loads((root/"load.json").read_text())
    start = r["base_ms"]/1000+r["warm"]
    end = start+r["seconds"]
    rows = [json.loads(t) for t in (root/"samples.jsonl").read_text().splitlines() if t]
    events = {"checkpoint": "zerometrics_checkpoints_total", "merge": "zerometrics_merges_total"}
    spans = {name: Windows([(max(a["time"], start), min(b["time"], end))
                            for a,b in zip(rows,rows[1:])
                            if a["time"]<end and b["time"]>start and b.get(key,0)>a.get(key,0)])
             for name,key in events.items()}
    # Count the complete interval from a scheduled dashboard wave until
    # its last response. Merge overlaps before binary search.
    waves = []
    for i,ms in enumerate(r.get("dashboard_round_max_ms",[])):
        begin = start + 10*i
        if not ms or begin>=end:
            continue
        stop = begin+ms/1000
        if waves and begin<=waves[-1][1]:
            waves[-1]=(waves[-1][0],max(waves[-1][1],stop))
        else:
            waves.append((begin,stop))
    dashboard=Windows(waves)
    windows = []
    path = root/"device.jsonl"
    device = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    for a,b in zip(device,device[1:]):
        if a["time"]<start or b["time"]>end or "flush_ms" not in b:
            continue
        ms = b["flush_ms"]-a["flush_ms"]
        ops = b["flush_ops"]-a["flush_ops"]
        if ms>=100 and ops:
            windows.append({"start":a["time"],"stop":b["time"],"flush_count":ops,"flush_ms":ms,
                            "mean_ms":ms/ops,"writes_mb":(b["write_sectors"]-a["write_sectors"])/2048})
    flush = Windows([(w["start"],w["stop"]) for w in windows])
    slow = total = covered = slow_covered = 0
    queued = after_start = both = 0
    with (root/"acked.bin").open("rb") as f:
        if f.read(8)!=b"ZMAC0001":
            raise ValueError("invalid ledger")
        while data:=f.read(32*16384):
            for _,_,at,ack,_,wait in struct.iter_unpack("<IIqqII",data):
                due,finished = at/1e6,ack/1e6
                if not start<=due<end:
                    continue
                over = ack-at>100000
                total += 1
                slow += int(over)
                if over:
                    queued += int(wait>100000)
                    after_start += int(ack-at-wait>100000)
                    both += int(wait>100000 and ack-at-wait>100000)
                dashboard.record(due,finished,over)
                for span in spans.values():
                    span.record(due,finished,over)
                if device and device[0]["time"]<=due<device[-1]["time"]:
                    covered += 1
                    slow_covered += int(over)
                    flush.record(due,finished,over)
    report = dict(start=start,end=end,requests=total,over_100ms=slow,
                  over_100ms_before_encoding=queued,over_100ms_from_encoding=after_start,
                  over_100ms_both=both,over_100ms_only_in_sum=slow-queued-after_start+both,
                  dashboard=dashboard.stats(total,slow),
                  completions={k:s.stats(total,slow) for k,s in spans.items()})
    if device and "flush_ms" in device[0]:
        report.update(device=device[0].get("name"),device_requests=covered,
                      device_over_100ms=slow_covered,**flush.stats(covered,slow_covered),
                      largest=sorted(windows,key=lambda w:w["flush_ms"],reverse=True)[:20])
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("trial",type=Path)
    args=parser.parse_args()
    print(json.dumps(investigate(args.trial),indent=2))
