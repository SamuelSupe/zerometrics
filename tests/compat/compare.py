#!/usr/bin/env python3
"""Replay upstream fixtures on two fresh live databases, using default PromQL options."""
import argparse
import base64
import collections
import contextlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import tenancy
from e2e import http, loopback_addrs, process, wait_ready

def groups(corpus):
    batch=[]
    name=""
    for line in corpus.open():
        record=json.loads(line)
        if "clear" in record:
            if any("expr" in c for c in batch): yield name,batch
            batch=[]
            name=record["clear"]
        else:
            batch.append(record)
    if any("expr" in c for c in batch): yield name,batch

def normalize(doc,ordered):
    data=doc.get("data") or {}
    timings=data.get("stats",{}).get("timings")
    if timings is not None:
        # Wall and CPU times are machine-specific. Retain all keys and
        # compare sample statistics exactly.
        for key in timings:
            assert math.isfinite(timings[key]) and timings[key]>=0
            timings[key]=0
    for key in ("infos","warnings"):
        if key in doc: doc[key].sort()
    if data.get("resultType") in ("matrix","vector") and not ordered and data.get("result") is not None:
        data["result"].sort(key=lambda r:sorted(r["metric"].items()))
    return doc

def equal(a,b):
    if a==b:return True
    if type(a)!=type(b):return False
    if isinstance(a,list):
        return len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b))
    if isinstance(a,dict):
        if a.keys()!=b.keys() or a.get("metric")!=b.get("metric"):return False
        return all(equal(v,b[k]) for k,v in a.items())
    if isinstance(a,str):
        # The two encoders use different scientific notation for some floats.
        try:
            x,y=float(a),float(b)
            return math.isclose(x,y,rel_tol=1e-12,abs_tol=1e-15) and (x!=0 or math.copysign(1,x)==math.copysign(1,y))
        except ValueError:pass
    return False

def query(url,c):
    args={"query":c["expr"]}
    if c["range"]:
        path="query_range"
        args.update(start=c["start"]/1000,end=c["end"]/1000,step=c["step"]/1000)
    else:
        path="query"
        args.update(time=c["start"]/1000)
    args.update(c.get("params",{}))
    headers=c.get("headers",{})
    encoded=urlencode(args)
    if c.get("post"):
        status,_,body=http(url+"/api/v1/"+path,encoded.encode(),{"Content-Type":"application/x-www-form-urlencoded",**headers})
    else:
        status,_,body=http(url+"/api/v1/"+path+"?"+encoded,headers=headers)
    return [status,normalize(json.loads(body),c["ordered"])]

def write(url,c):
    status,headers,body=http(url+"/api/v1/write",base64.b64decode(c["block"]),{
        "X-Prometheus-Remote-Write-Version":"2.0.0","Content-Encoding":"snappy",
        "Content-Type":"application/x-protobuf;proto=io.prometheus.write.v2.Request"})
    count=sum(int(headers.get("X-Prometheus-Remote-Write-"+k+"-Written",0)) for k in ["Samples","Histograms"])
    return [status,count,body.decode()[:500]]

def run(a,group,name,commands,report,summary):
    with tempfile.TemporaryDirectory() as tmp,contextlib.ExitStack() as stack:
        path=Path(tmp)
        (path/"prom.yaml").write_text("global:\n  evaluation_interval: 1m\nstorage:\n  tsdb:\n    out_of_order_time_window: 100y\n")
        ref,local,grpc=loopback_addrs(3, stack=stack)
        servers=[
          [a.prometheus,"--config.file="+str(path/"prom.yaml"),"--web.listen-address="+ref,
           "--web.enable-remote-write-receiver","--storage.tsdb.path="+str(path/"prom"),
           "--storage.tsdb.retention.time=100y","--log.level=error"],
          [a.binary,"--config",tenancy.local(path,tenants=[dict(id="101",name="compat",policy=dict(backfill_window="100y"))]),"--http-addr",local,"--grpc-addr",grpc,"--data-dir",str(path/"zm")]
        ]
        urls=["http://"+ref, "http://"+local]
        procs=[stack.enter_context(process(cmd,path/f"{i}.log")) for i,cmd in enumerate(servers)]
        for proc,url in zip(procs,urls):wait_ready(proc,url)
        invalid=None
        for c in commands:
            if "block" in c:
                results=[write(u,c) for u in urls]
                for i,(status,count,body) in enumerate(results):
                    if status//100!=2 or count!=c["count"]:
                        invalid="reference_load_error" if i==0 else "load_error"
                        print(json.dumps(dict(file=name,group=group,category=invalid,expected=c["count"],writes=results)),file=report,flush=True)
                        break
                continue
            entry=dict(group=group,file=name,**c)
            if invalid:
                category=invalid
            else:
                actual=[query(u,c) for u in urls]
                entry["status"]=actual[0][0]
                if "success" in c and (actual[0][0]==200)!=c["success"]:
                    category="unexpected_reference_response"
                    entry.update(prometheus=actual[0],zerometrics=actual[1])
                elif equal(*actual):
                    category="match" if actual[0][0]==200 else "matching_error"
                else:
                    category="mismatch"
                    entry.update(prometheus=actual[0],zerometrics=actual[1])
            summary[category]+=1
            entry.update(category=category)
            print(json.dumps(entry,ensure_ascii=False),file=report,flush=True)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--corpus",type=Path)
    parser.add_argument("--features",type=Path,help="JSON inventory printed by features.go")
    parser.add_argument("--report",type=Path,required=True)
    parser.add_argument("--binary",default="zerometrics")
    parser.add_argument("--prometheus",default="prometheus")
    parser.add_argument("--only",default=None,help="comma separated group IDs")
    args=parser.parse_args()
    if not args.corpus and not args.features:parser.error("provide --corpus or --features")
    if "orbstack" not in os.uname().release.lower():sys.exit("run in OrbStack")
    if "version 3.17.0 " not in subprocess.check_output([args.prometheus,"--version"],text=True):
        sys.exit("Require Prometheus 3.17.0")
    os.environ.update(GOMAXPROCS="2",TOKIO_WORKER_THREADS="2")
    selected=set(map(int,args.only.split(","))) if args.only else None
    summary=collections.Counter()
    with args.report.open("w") as report:
        if args.corpus:
            for i,(name,cmds) in enumerate(groups(args.corpus)):
                if selected is not None and i not in selected:continue
                run(args,i,name,cmds,report,summary)
                if i%25==0:print(i,name,dict(summary),flush=True)
        if args.features:
            from matrix import cases, sliding
            run(args,-1,"feature_matrix",cases(json.loads(args.features.read_text())),report,summary)
            run(args,-2,"sliding_windows",sliding(),report,summary)
    print(dict(summary))
    if not summary or summary.keys()-{"match","matching_error"}:sys.exit(1)

if __name__=="__main__":main()
