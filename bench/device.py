"""Read-only sampling of the Linux guest's shared block device counters."""
from pathlib import Path
import argparse
import json
import os
import subprocess
from functools import lru_cache
import time


@lru_cache(maxsize=1)
def process_group():
    for row in Path("/proc/self/cgroup").read_text().splitlines():
        if row.startswith("0::/"):
            return Path("/sys/fs/cgroup")/row[4:]
    return None


def resource_limits():
    result = {"affinity": sorted(os.sched_getaffinity(0))}
    group = process_group()
    if group is not None:
        for name in ("cpu.max", "memory.max", "memory.swap.max"):
            try:
                result[name] = (group/name).read_text().strip()
            except OSError:
                pass
    return result


def process_usage():
    usage = {}
    group = process_group()
    if group is not None:
        for name in ("memory.current", "memory.swap.current", "memory.events", "cpu.stat"):
            try:
                value = (group/name).read_text()
            except OSError:
                continue
            if name.endswith(".current"):
                usage[name] = int(value)
            else:
                usage[name] = {k: int(v) for k, v in (line.split() for line in value.splitlines())}
    return usage


@lru_cache(maxsize=16)
def mount(path):
    return subprocess.check_output(["findmnt","-no","SOURCE,FSTYPE,OPTIONS","-T",str(path)],text=True).strip()

@lru_cache(maxsize=16)
def device_for(path):
    dev=os.stat(path).st_dev
    entry=Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}")
    if not entry.is_dir():
        # btrfs gives subvolumes anonymous device numbers.
        source=mount(path).split("[")[0].split()[0]
        if not source.startswith("/dev/"):return None
        entry=Path("/sys/class/block")/Path(source).name
        if not entry.is_dir():return None
    entry=entry.resolve()
    return entry.parent if (entry/"partition").exists() else entry

def stats(device):
    if device is None:return {}
    values=list(map(int,(device/"stat").read_text().split()))
    keys="read_ops read_merged read_sectors read_ms write_ops write_merged write_sectors write_ms pending busy_ms weighted_ms discard_ops discard_merged discard_sectors discard_ms flush_ops flush_ms".split()
    fields=dict(zip(keys,values))
    fields["name"]=device.name
    for row in Path("/proc/meminfo").read_text().splitlines():
        if row.startswith(("Dirty:","Writeback:","MemAvailable:")):
            key,val,*_=row.split()
            fields[key[:-1]+"_kib"]=int(val)
    return fields

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("directory",type=Path)
    parser.add_argument("--seconds",type=float,default=300)
    parser.add_argument("--interval",type=float,default=.25)
    args=parser.parse_args()
    if "orbstack" not in os.uname().release.lower():raise SystemExit("run in OrbStack")
    if args.interval<.05:raise SystemExit("interval must be at least 50ms")
    device=device_for(args.directory)
    stop=time.monotonic()+args.seconds
    with (args.directory/"device.jsonl").open("x") as log:
        while time.monotonic()<stop:
            print(json.dumps({"time":time.time(),**stats(device)}),file=log,flush=True)
            time.sleep(args.interval)

if __name__=="__main__":main()
