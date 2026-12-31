#!/usr/bin/env python3
"""Cgroup-bounded mixed protocol acceptance and SIGKILL recovery, inside OrbStack."""
import argparse
import json
import math
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import time
import tempfile
from device import mount
from urllib.request import urlopen
import access

from run import limited,new_port,ready,resource,snapshot,disk_usage
from verify import query,write,series

def save(path,obj):
    path.write_text(json.dumps(obj,indent=2))

def stop(unit):
    subprocess.run(["systemctl","--user","stop",unit],stderr=subprocess.DEVNULL)

def terminate(unit):
    subprocess.run(["systemctl","--user","kill","--signal=KILL","--kill-whom=main",unit],check=True)

def run_generator(gen,base,grpc,a,stamp,out,resume=0):
    cmd=limited(gen,4,6)+["--wait","--pipe",shutil.which("zmmixed"),"-url",base,"-grpc",grpc,"-pools",str(a.pools),
        "-workers",str(a.workers),"-base-ms",str(stamp),"-out",str(out),"-resume",str(resume)]
    if resume:
        cmd+=["-warm","0","-seconds","20","-panels","0"]
    else:
        cmd+=["-warm",str(a.warm),"-seconds",str(a.seconds),"-panels",str(a.panels),"-overtime","70" if a.crash else "0"]
    save(out/"client-command.json",cmd)
    with (out/"load.json").open("w") as data,(out/"client.log").open("w") as log:
        return subprocess.Popen(cmd,stdout=data,stderr=log)

def read_ledgers(out,frames):
    # Ledger entries are appended at response completion, so only the latest
    # acknowledged round per frame is needed for the initial readiness probe.
    data=(out/"acked.bin").read_bytes()
    assert data[:8]==b"ZMAC0001" and (len(data)-8)%32==0
    last={}
    for i,frame,_,ack,_,_ in struct.iter_unpack("<IIqqII",memoryview(data)[8:]):
        last[frame]=max(last.get(frame,-1),i//frames)
    return last

def probe(base,pools,stamp,latest,start):
    # For the first Delta pool, the delayed event has already acquired a
    # successor in the prefill. Both cumulative values must reflect the repair.
    pool=pools*90//100
    lag={0:718,1:30}.get(pool%10,2)
    k=720+latest[pool//2]-lag
    host=k%1000
    expected=[(k+1)*(host%5+1),(k+2)*(host%5+1)]
    expr='zm_delta_total{pool="'+str(pool)+'",instance="host-'+str(host)+'"}'
    actual=[]
    for j in range(2):
        result=query(base,expr,stamp/1000+(k+j-720)*10)
        actual.append(float(result[0]["value"][1]) if result else None)
    sec=time.monotonic()-start
    now=int(time.time()*1000)
    payload=series({"__name__":"zm_recovery_probe"},[(now,37.)])
    status,_,_=write(base,payload)
    result=query(base,"zm_recovery_probe",now/1000)
    return dict(delta_expected=expected,delta_actual=actual,old_ok=expected==actual,old_read_s=sec,
                new_ok=status//100==2 and len(result)==1 and float(result[0]["value"][1])==37.,
                read_write_s=time.monotonic()-start)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--out",type=Path,required=True)
    ap.add_argument("--volume",type=Path,help="existing OrbStack mount for the scratch database")
    ap.add_argument("--config",type=Path,default=Path(__file__).with_name("mixed.yaml"))
    ap.add_argument("--pools",type=int,default=10_000)
    ap.add_argument("--panels",type=int,default=50)
    ap.add_argument("--workers",type=int,default=64)
    ap.add_argument("--seconds",type=int,default=300)
    ap.add_argument("--warm",type=int,default=60)
    ap.add_argument("--lead",type=int,default=100,help="seconds allowed to generate history and start the server")
    ap.add_argument("--wal",choices=["sync","async"],default="sync")
    ap.add_argument("--crash",action="store_true")
    ap.add_argument("--resume",action="store_true",help="resume at offered rate for 20s after the restart")
    ap.add_argument("--drain",type=int,default=0,help="maximum seconds to wait for rollups after stopping the load")
    ap.add_argument("--audit",action="store_true")
    ap.add_argument("--keep",action="store_true")
    ap.add_argument("--no-zerolang",action="store_true")
    a=ap.parse_args()
    if "orbstack" not in os.uname().release.lower():sys.exit("run in an OrbStack Linux machine")
    out=a.out.absolute()
    out.mkdir(parents=True,exist_ok=False)
    root=Path(tempfile.mkdtemp(prefix="zm-mixed-",dir=a.volume.resolve())) if a.volume else out
    db=root/"data"
    unit="zm-mixed-"+str(os.getpid())
    gen=unit+"-client"
    addr=f"127.0.0.1:{new_port()}"
    grpc=f"127.0.0.1:{new_port()}"
    base="http://"+addr
    stamp=(int(time.time())+a.lead)*1000
    tools={k:shutil.which(k) for k in ("zmmixed","zmfixture","zerometrics")}
    if not all(tools.values()):raise SystemExit("missing binaries")
    shutil.copyfile(a.config,out/"config.yaml")
    config=access.standalone(base,a.config,grpc=grpc)
    fixture=[tools["zmfixture"],"seed","--tenant-id","101","--config",config,"--pools",str(a.pools),"--base-ms",str(stamp),"--data-dir",str(db)]
    start=limited(unit,8,16)+["-p","StandardOutput=append:"+str(out/"server.log"),"-p","StandardError=inherit",
        tools["zerometrics"],"--http-addr",addr,"--grpc-addr",grpc,"--wal",a.wal,"--config",config,"--data-dir",str(db),"--expected-series",str(a.pools*1000)]
    if a.no_zerolang:start+=["--no-zerolang"]
    hashes=subprocess.check_output(["sha256sum",*tools.values()],text=True).splitlines()
    digests={name:line.split()[0] for name,line in zip(tools,hashes)}
    save(out/"commands.json",dict(seed=fixture,server=start,seconds=a.seconds,warm=a.warm,
        hashes=hashes,generator_sha256=digests["zmmixed"],server_sha256=digests["zerometrics"],
        version=subprocess.check_output([tools["zerometrics"],"--version"],text=True).strip(),
        arch=os.uname().machine,cpu_count=os.cpu_count(),
        kernel=os.uname().release,disk_free=shutil.disk_usage(root).free,mount=mount(root)))
    seedcmd=limited(unit+"-seed",8,16)+["--wait","--pipe","--setenv=RAYON_NUM_THREADS=6"]+fixture
    with (out/"seed.json").open("w") as log:subprocess.run(seedcmd,stdout=log,check=True)
    print("seed",(out/"seed.json").read_text().strip(),flush=True)
    summary={}
    def launch():
        started=time.monotonic()
        subprocess.run(start,check=True)
        ready(base,unit,"/-/ready")
        return started,time.monotonic()-started
    def health():
        return json.load(urlopen(access.request(base,"/api/v1/status/tiers"),timeout=15))["data"]
    def measure():
        s=snapshot(base,unit,db)
        s["disk"]=disk_usage(db)
        try:s["generator"]=resource(gen)
        except FileNotFoundError:s["generator"]={}
        return s
    try:
        _,summary["startup_s"]=launch()
        initial=measure()
        save(out/"initial.json",initial)
        assert initial["zerometrics_series"]==a.pools*1000
        assert initial["zerometrics_samples_recovered"]==json.loads((out/"seed.json").read_text())["samples"]
        print("ready",round(summary["startup_s"],3),"s, lead",round(stamp/1000-time.time(),2),flush=True)
        client=run_generator(gen,base,grpc,a,stamp,out)
        stop_at=stamp/1000+a.warm+a.seconds
        killed=False
        with (out/"samples.jsonl").open("w") as log:
            while client.poll() is None:
                s=measure()
                print(json.dumps(s),file=log,flush=True)
                to_end=stop_at-time.time()
                if a.crash and to_end<=-.5 and (s["zerometrics_head_points"]>=29_000_000 or to_end<=-45):
                    summary["before_kill"]=s
                    summary["before_tiers"]=health()
                    summary["killed_ms"]=int(time.time()*1000)
                    terminate(unit)
                    killed=True
                    break
                try:client.wait(timeout=.25 if a.crash and to_end<2 else 3)
                except subprocess.TimeoutExpired:pass
            client.wait(timeout=45)
            if not killed:print(json.dumps(measure()),file=log,flush=True)
        if client.returncode:
            raise RuntimeError((out/"client.log").read_text()[-900:])
        report=json.loads((out/"load.json").read_text())
        print({k:report[k] for k in ("timed_samples","ack_per_sec","write","query")},flush=True)
        if killed:
            stop(unit)
            last=read_ledgers(out,a.pools//2)
            started,summary["ready_s"]=launch()
            summary["probe"]=probe(base,a.pools,stamp,last,started)
            summary["after_restart"]=measure()
            print("recovered",summary["probe"],flush=True)
            save(out/"recovery.json",summary)
            if a.resume:
                resume=math.ceil((time.time()+1-stamp/1000)/10)
                run=out/"resumed"
                run.mkdir()
                child=run_generator(gen,base,grpc,a,stamp,run,resume)
                if child.wait(timeout=75):raise RuntimeError((run/"client.log").read_text()[-500:])
                summary["recovered_load"]=json.loads((run/"load.json").read_text())
                summary["to_resumed_load_s"]=stamp/1000+resume*10-(summary["killed_ms"]/1000)
                for name in ["acked.bin","uncertain.bin"]:
                    with (out/name).open("ab") as log:log.write((run/name).read_bytes()[8:])
        if a.drain:
            before=time.monotonic()
            urlopen(access.request(base,"/api/v1/admin/tsdb/checkpoint",data=b""),timeout=60).read()
            with (out/"drain.jsonl").open("w") as log:
                while True:
                    state=health()
                    elapsed=time.monotonic()-before
                    metrics=measure()
                    pending=metrics.get("zerometrics_merge_pending_bytes",0)
                    print(json.dumps({"elapsed":elapsed,"disk":metrics["disk"],"resources":metrics["resources"],
                                      "merge_pending":pending,**state}),file=log,flush=True)
                    if (not pending and not any(t["pending_windows"] for t in state["tiers"])) or elapsed>=a.drain or state["lastError"]:break
                    time.sleep(1)
            summary["drain_s"]=time.monotonic()-before
        summary["final"]=measure()
        summary["tiers"]=health()
        save(out/"recovery.json",summary)
    finally:
        stop(gen)
        stop(unit)
    if a.audit:
        if subprocess.check_output(["sha256sum",*tools.values()],text=True).splitlines()!=hashes:
            raise RuntimeError("binaries changed during run")
        verify=fixture.copy()
        verify[1]="verify"
        verify+=["--ledger",str(out/"acked.bin"),"--issued",str(out/"uncertain.bin")]
        cmd=limited(unit+"-audit",8,16)+["--wait","--pipe","--setenv=RAYON_NUM_THREADS=6"]+verify
        with (out/"audit.json").open("w") as log:rc=subprocess.run(cmd,stdout=log).returncode
        print("audit",(out/"audit.json").read_text().strip(),flush=True)
        if rc:sys.exit(rc)
    if not a.keep:
        shutil.rmtree(db)
        if a.volume:root.rmdir()
    if a.crash and not killed:sys.exit("fault target was not reached")
    if report["timed_samples"]!=a.pools*100*a.seconds or report["write"]["errors"] or report["query"]["errors"]:
        sys.exit("incomplete or incorrect workload")

if __name__=="__main__":main()
