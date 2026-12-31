#!/usr/bin/env python3
"""Probe synchronous journal latency in disposable files on the selected OrbStack mounts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
import io
import json
import math
import mmap
import os
from pathlib import Path
import random
import tempfile
import time
from device import device_for,stats,mount

def reserve(fd,size):
    # KEEP_SIZE leaves bytes beyond EOF invisible to recovery.
    libc=ctypes.CDLL(None,use_errno=True)
    if libc.fallocate(fd,1,ctypes.c_longlong(0),ctypes.c_longlong(size)):
        n=ctypes.get_errno()
        raise OSError(n,os.strerror(n))

def summary(values):
    x=sorted(values)
    return {key:round(x[math.ceil(len(x)*p)-1],3) for key,p in [("p50",.50),("p95",.95),("p99",.99),("p999",.999),("max",1.)]}

def trial(directory,method,a,log,epoch=None):
    assert method in ("append","dsync","reserve","overwrite","direct")
    direct=method=="direct"
    size=math.ceil(a.bytes/4096)*4096 if direct else a.bytes
    batches=math.ceil(a.seconds*1000/a.interval_ms)
    volume=directory.resolve()
    device=device_for(volume)
    with tempfile.TemporaryDirectory(dir=volume,prefix="zm-sync-") as tmp:
        fd=os.open(Path(tmp)/"journal",os.O_RDWR|os.O_CREAT|os.O_EXCL|(os.O_DIRECT if direct else 0),0o600)
        try:
            if method=="reserve":reserve(fd,batches*size)
            if method=="overwrite":
                page=os.urandom(1<<20)
                for off in range(0,batches*size,len(page)):
                    if os.write(fd,page)!=len(page):raise OSError("short pre-fill")
                os.fdatasync(fd)
            d=os.open(tmp,os.O_DIRECTORY)
            try:os.fsync(d)
            finally:os.close(d)
            with mmap.mmap(-1,size) as buf:
                buf[:]=os.urandom(size)
                before=stats(device)
                start=time.monotonic() if epoch is None else epoch
                if time.monotonic()>start+.05:
                    raise RuntimeError("missed paired start")
                wall_start=time.time()+(start-time.monotonic())
                times=[]
                latency=[]
                period=a.interval_ms/1000
                for batch in range(batches):
                    due=start+batch*period
                    remain=due-time.monotonic()
                    if remain>0:time.sleep(remain)
                    buf[:8]=batch.to_bytes(8,"little")
                    submitted=time.monotonic()
                    n=os.pwritev(fd,[buf],batch*size,os.RWF_DSYNC if method in ("dsync","direct") else 0)
                    if n!=size:raise OSError("short WAL write")
                    if method not in ("dsync","direct"):os.fdatasync(fd)
                    finished=time.monotonic()
                    times.append((finished-submitted)*1000)
                    latency.append((finished-due)*1000)
                    if latency[-1]>a.stop_ms:break
                elapsed=time.monotonic()-start
            post=stats(device)
            print(json.dumps({"volume":str(volume),"mount":mount(volume),"method":method,"size":size,"period_ms":a.interval_ms,
                              "seconds":elapsed,"batches":len(times),"expected":batches,
                              "io_ms":summary(times),"scheduled_ms":summary(latency),"over_100ms":sum(v>100 for v in latency),
                              "device_before":before,"device_after":post,"start":wall_start,"paired":epoch is not None,
                              "io_us":[round(v*1000) for v in times],"scheduled_us":[round(v*1000) for v in latency]}),file=log,flush=True)
            print(method,volume,"IO",summary(times),"scheduled",summary(latency),flush=True)
        finally:os.close(fd)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("volume",type=Path,nargs="+")
    ap.add_argument("--output",type=Path,required=True)
    ap.add_argument("--seconds",type=float,default=30)
    ap.add_argument("--interval-ms",type=float,default=8)
    ap.add_argument("--bytes",type=int,default=190464)
    ap.add_argument("--stop-ms",type=int,default=5000)
    ap.add_argument("--methods",default="append,reserve,overwrite,dsync,direct")
    ap.add_argument("--rounds",type=int,default=2)
    ap.add_argument("--paired",action="store_true",help="simultaneous append+fdatasync probes on two mounts")
    a=ap.parse_args()
    if "orbstack" not in os.uname().release.lower():raise SystemExit("requires OrbStack")
    methods=a.methods.split(",")
    if a.bytes<=0 or a.interval_ms<=0 or a.seconds<=0 or a.rounds<1:
        ap.error("sample size, interval, duration, and repetitions must be positive")
    if a.paired:
        if methods!=["append"] or len(a.volume)!=2:
            ap.error("paired probes require two volumes and --methods append")
        with a.output.open("x") as f, ThreadPoolExecutor(max_workers=2) as pool:
            for _ in range(a.rounds):
                buffers=[io.StringIO(),io.StringIO()]
                epoch=time.monotonic()+1
                jobs=[pool.submit(trial,v,"append",a,b,epoch) for v,b in zip(a.volume,buffers)]
                for job,buf in zip(jobs,buffers):
                    job.result()
                    f.write(buf.getvalue())
                    f.flush()
        return
    trials=[(v,m) for v in a.volume for m in methods]
    rng=random.Random(3937)
    with a.output.open("x") as f:
        for _ in range(a.rounds):
            rng.shuffle(trials)
            for volume,method in trials:
                try:trial(volume,method,a,f)
                except OSError as e:
                    print(json.dumps({"volume":str(volume),"method":method,"error":str(e)}),file=f,flush=True)
                    print(method,volume,e,flush=True)
if __name__=="__main__":main()
