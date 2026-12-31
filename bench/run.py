#!/usr/bin/env python3
"""Run one local, resource-limited trial in OrbStack. Preserve evidence separately from scratch data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen
import access
import verify
import device

def new_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]

def limited(unit,cpu,mem):
    return ["systemd-run","--user","--collect","--quiet","--unit",unit,
            "-p",f"CPUQuota={cpu*100}%","-p",f"MemoryMax={mem}G","-p","MemorySwapMax=0",
            "--setenv",f"GOMAXPROCS={cpu}","--setenv",f"TOKIO_WORKER_THREADS={cpu}",
            "--setenv",f"RAYON_NUM_THREADS={max(1,cpu//4)}", *access.systemd()]

def resource(unit):
    group=subprocess.run(["systemctl","--user","show","--value","-p","ControlGroup",unit],capture_output=True,text=True).stdout.strip().lstrip("/")
    if not group:return {}
    p=Path("/sys/fs/cgroup")/group
    if not (p/"memory.current").exists():
        return {}
    stat=dict(line.split() for line in (p/"cpu.stat").read_text().splitlines())
    mem=dict(line.split() for line in (p/"memory.stat").read_text().splitlines())
    io={}
    for pid in (p/"cgroup.procs").read_text().split():
        try:
            for row in (Path("/proc")/pid/"io").read_text().splitlines():
                key,val=row.split(":")
                io[key]=io.get(key,0)+int(val)
        except (FileNotFoundError,ProcessLookupError,PermissionError):
            continue
    return dict(memory=int((p/"memory.current").read_text()),peak=int((p/"memory.peak").read_text()),io=io,
                swap=int((p/"memory.swap.current").read_text()),
                memory_max=(p/"memory.max").read_text().strip(),cpu_max=(p/"cpu.max").read_text().strip(),
                anon=int(mem["anon"]),file=int(mem["file"]),cpu_us=int(stat["usage_usec"]),throttled_us=int(stat.get("throttled_usec",0)))

def disk_usage(path):
    logical=allocated=0
    for root,_,files in os.walk(path):
        for filename in files:
            try:
                st=os.stat(os.path.join(root,filename))
                logical+=st.st_size
                allocated+=st.st_blocks*512
            except FileNotFoundError:
                pass  # a merge retired a part between listing and stat
    return {"bytes":logical,"allocated":allocated}

def snapshot(base,unit,directory):
    result={"time":time.time(),"resources":resource(unit),"load":os.getloadavg(),
            "cpu":list(map(int,Path("/proc/stat").read_text().splitlines()[0].split()[1:]))}
    result["device"]=device.stats(device.device_for(directory))
    txt=urlopen(access.request(base,"/metrics"),timeout=8).read().decode()
    for line in txt.splitlines():
        if re.match(r'^(zerometrics_|vm_(rows_(inserted|added|ignored|pending|dropped)|pending|merges_|parts|data_size_bytes|cache_size_bytes\{type="storage/tsid"|slow_row_inserts|new_timeseries_created|active_merges|concurrent_insert|http_requests_total\{path="/api/v1/write")|process_resident_memory_bytes)',line):
            k,v=line.rsplit(" ",1)
            result[k]=float(v)
    return result

def ready(base,unit,path):
    begin=time.monotonic()
    while time.monotonic()-begin<90:
        try:
            if urlopen(base+path,timeout=1).status==200:
                return time.monotonic()-begin
        except OSError:
            if subprocess.run(["systemctl","--user","is-active","--quiet",unit]).returncode:
                raise RuntimeError(f"{unit} exited")
            time.sleep(.05)
    raise TimeoutError("readiness")

def drain(base,unit,scratch,target,output,timeout):
    """Flush after the timed observations. Do not use before a crash test."""
    path="/api/v1/admin/tsdb/checkpoint" if target=="zm" else "/internal/force_flush"
    began=time.monotonic()
    with urlopen(access.request(base,path,data=b""),timeout=max(60,timeout)) as resp:
        status=resp.status
        resp.read()
    with (output/"drain.jsonl").open("x") as log:
        while True:
            s=snapshot(base,unit,scratch)
            s["elapsed"]=time.monotonic()-began
            s["disk"]=disk_usage(scratch)
            print(json.dumps(s),file=log,flush=True)
            pending={k:v for k,v in s.items() if v and k.startswith(("vm_pending_rows{","vm_active_merges{",
                "zerometrics_checkpoint_pending","zerometrics_merge_pending_bytes","zerometrics_queue_requests"))}
            if not pending or s["elapsed"]>=timeout:
                return dict(endpoint=path,status=status,seconds=s["elapsed"],pending=pending,drained=not pending)
            time.sleep(1)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("target",choices=["zm","vm"])
    ap.add_argument("--binary",default=None)
    ap.add_argument("--output",required=True,type=Path)
    ap.add_argument("--volume",type=Path,help="existing OrbStack mount for the scratch database")
    ap.add_argument("--wal",choices=["sync","async","default"],default="async")
    ap.add_argument("--series",type=int,default=1000000)
    ap.add_argument("--rate",type=int,default=1000000)
    ap.add_argument("--seconds",type=int,default=60)
    ap.add_argument("--warm",type=int,default=10)
    ap.add_argument("--workers",type=int,default=20)
    ap.add_argument("--batch",type=int,default=2000)
    ap.add_argument("--panels",type=int,default=0)
    ap.add_argument("--config",type=Path)
    ap.add_argument("--keep-data",action="store_true")
    ap.add_argument("--cold-start",action="store_true",help="include first series creation in the warmup")
    ap.add_argument("--server-flag",action="append",default=[])
    ap.add_argument("--load-flag",action="append",default=[])
    ap.add_argument("--settle",type=int,default=4)
    ap.add_argument("--drain",type=int,default=0,help="wait this long for a post-test flush and background merges")
    ap.add_argument("--restart",choices=["none","clean","crash"],default="none")
    ap.add_argument("--audit",default="0",help="number of pools or all for per-series counts")
    a=ap.parse_args()
    if a.restart=="crash" and a.drain:ap.error("do not flush before an unclean restart")
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("run in a Linux OrbStack machine")
    output=a.output.absolute()
    output.mkdir(parents=True,exist_ok=False)
    scratch=Path(tempfile.mkdtemp(prefix="data-",dir=a.volume.resolve() if a.volume else output))
    addr=f"127.0.0.1:{new_port()}"
    base="http://"+addr
    unit=f"zm-bench-{os.getpid()}"
    gen=unit+"-load"
    exe=shutil.which(a.binary or ("zerometrics" if a.target=="zm" else "victoria-metrics-prod"))
    if not exe:raise SystemExit("missing database binary")
    if a.target=="vm":
        cmd=[exe,"-storageDataPath="+str(scratch),"-httpListenAddr="+addr]
        if a.wal=="async":cmd+=["-inmemoryDataFlushInterval=1s","-search.latencyOffset=0s"]
        elif a.wal=="sync":raise SystemExit("VM has no equivalent synchronous WAL")
    else:
        cmd=[exe,"--data-dir",str(scratch),"--http-addr",addr,"--grpc-addr","127.0.0.1:0","--expected-series",str(a.series)]
        if a.wal!="default":cmd+=["--wal",a.wal]
        cmd+=["--config",access.standalone(base,a.config)]
    start=limited(unit,8,16)+["-p","StandardOutput=append:"+str(output/"server.log"),"-p","StandardError=inherit"]+cmd+a.server_flag
    workload=limited(gen,4,6)+["--wait","--pipe",shutil.which("zmbench"),"-url",base,
        "-series",str(a.series),"-rate",str(a.rate),"-seconds",str(a.seconds),"-warm",str(a.warm),
        "-workers",str(a.workers),"-panels",str(a.panels),"-batch",str(a.batch)]+([] if a.cold_start else ["-prepare"])+a.load_flag
    def digest(exe):
        with open(exe,"rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
    checksums={f:digest(f) for f in (exe,shutil.which("zmbench"))}
    version=subprocess.check_output([exe,"-version" if a.target=="vm" else "--version"],stderr=subprocess.STDOUT,text=True).strip()
    (output/"commands.json").write_text(json.dumps({"server":start,"workload":workload,"sha256":checksums,
        "tenant_settings":access.settings(cmd+a.server_flag) if a.target=="zm" else None,
        "version":version,"generator_sha256":checksums[shutil.which("zmbench")],"server_sha256":checksums[exe],
        "kernel":os.uname().release,"arch":os.uname().machine,"cpu_count":os.cpu_count(),
        "disk_free":shutil.disk_usage(scratch).free,"mount":device.mount(scratch),
        "requested_restart":a.restart,"audit":a.audit,"drain_timeout":a.drain,"settle":a.settle},indent=2))
    try:
        subprocess.run(start,check=True)
        path="/-/ready" if a.target=="zm" else "/health"
        elapsed=ready(base,unit,path)
        print("started",a.target,base,round(elapsed,3),flush=True)
        with open(output/"load.json","w") as out,open(output/"client.log","w") as err,open(output/"samples.jsonl","w") as log:
            client=subprocess.Popen(workload,stdout=out,stderr=err)
            def take():
                s=snapshot(base,unit,scratch)
                s["disk"]=disk_usage(scratch)
                try:s["generator"]=resource(gen)
                except FileNotFoundError:s["generator"]={}
                print(json.dumps(s),file=log,flush=True)
            while client.poll() is None:
                take()
                try:client.wait(timeout=3)
                except subprocess.TimeoutExpired:pass
            if client.returncode:raise RuntimeError("load failed: "+(output/"client.log").read_text()[-1000:])
            take()
            time.sleep(a.settle)
            take()
        report=json.loads((output/"load.json").read_text())
        print(json.dumps({k:v for k,v in report.items() if k!="dashboard_round_max_ms"}),flush=True)
        if report["stopped"] or report["write"]["failures"]:return
        result={"cold_ready_s":elapsed,"settle":a.settle,"restart":a.restart}
        if a.drain:
            result["drain"]=drain(base,unit,scratch,a.target,output,a.drain)
            (output/"recovery.json").write_text(json.dumps(result,indent=2))
        if a.restart!="none":
            if a.restart=="crash":
                subprocess.run(["systemctl","--user","kill","--signal=KILL","--kill-whom=main",unit],check=True)
            subprocess.run(["systemctl","--user","stop",unit],stderr=subprocess.DEVNULL)
            if digest(exe)!=checksums[exe]:raise RuntimeError("binary changed during run")
            restarted=time.monotonic()
            subprocess.run(start,check=True)
            ready(base,unit,path)
            result["ready_s"]=time.monotonic()-restarted
            result["probe"]=verify.probe(base,report,restarted,auth=a.target=="zm")
            result["after"]=snapshot(base,unit,scratch)
            (output/"recovery.json").write_text(json.dumps(result,indent=2))
        if a.audit!="0":
            result["audit"]=verify.audit(base,report,a.panels,a.audit,auth=a.target=="zm")
            print(result["audit"],flush=True)
        (output/"recovery.json").write_text(json.dumps(result,indent=2))
    except BaseException:
        if (output/"server.log").exists():
            print((output/"server.log").read_text()[-2000:],file=sys.stderr)
        raise
    finally:
        for service in (gen,unit):
            subprocess.run(["systemctl","--user","stop",service],stderr=subprocess.DEVNULL)
        if not a.keep_data:
            shutil.rmtree(scratch)

if __name__=="__main__": main()
