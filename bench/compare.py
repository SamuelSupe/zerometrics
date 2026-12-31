#!/usr/bin/env python3
"""Bracket Remote Write throughput. Never turn a failed or unverified run into a speedup."""
import argparse
import access
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
from report import read,summarize

def check(root,switch=False):
    cmd=read(root/"commands.json")
    r=summarize(root)
    name=root.name
    if r["workload"]!="remote_write" or not r.get("dense"):
        raise ValueError(f"{name}: expected dense Remote Write with an independent query oracle")
    expected=(4050*r["offered"]+r["series"]-1)//r["series"]
    if not r["prepared"] or r["panel_seed"]!=expected:
        raise ValueError(f"{name}: expected 4050 seconds of panel history at the offered cadence")
    if r.get("churn_every"):
        raise ValueError(f"{name}: churn is reported independently of the fixed-cardinality benchmark")
    mode={"vm":"async-1s","zm":"async"}[r["engine"]]
    if r["mode"]!=mode or cmd["requested_restart"]!="clean" or cmd["audit"]!="all" or not cmd["drain_timeout"]:
        raise ValueError(f"{name}: need 1s asynchronous settings, drain, clean restart and all-series audit")
    server=cmd["server"]
    if r["engine"]=="zm":
        if switch and not r["zerolang"] and server[-1]=="--no-zerolang":
            server=server[:-1]
        elif not r["zerolang"] or "--no-zerolang" in server:
            raise ValueError(f"{name}: zerolang setting does not match telemetry")
        server=access.standard_flags(server,cmd.get("tenant_settings"))
        if server[-2:]!=["--wal","async"]:
            raise ValueError(f"{name}: unrecognized ZeroMetrics runtime settings")
    elif server[-2:]!=["-inmemoryDataFlushInterval=1s","-search.latencyOffset=0s"]:
        raise ValueError(f"{name}: unrecognized VM runtime settings")
    if r["series"]!=10_000_000 or r["batch"]!=2000 or r["panels"]!=50 or r["period_ms"]!=10_000:
        raise ValueError(f"{name}: expected 10M series, 2000-point batches and 50 panels every 10s")
    return r

def classify(rows,minimum,repeats):
    groups=defaultdict(list)
    for r in rows:
        groups[r["offered"]].append(r)
    by_rate=[]
    for rate,group in sorted(groups.items()):
        flags=[]
        for r in group:
            if r["seconds"]<minimum or r["missing"]:
                flags.append("incomplete")
            elif r["status"]=="passed":
                flags.append("passed")
            elif r["failed"] and all(x in ("write p99","query p99","growing sender backlog","growing unflushed queue")
                                    or x.startswith("sustained backlog:") for x in r["failed"]):
                flags.append("failed")
            else:
                # A mismatching answer or an interrupted load needs separate
                # investigation. It cannot establish a competitor's ceiling.
                flags.append("invalid")
        passed=[r["measured_ack_sps"] for r,f in zip(group,flags) if f=="passed"]
        status=flags[0] if len(flags)>=repeats and len(set(flags))==1 else "unresolved"
        by_rate.append(dict(rate=rate,status=status,runs=[r["name"] for r in group],results=flags,
            minimum_repeated_sps=min(passed) if status=="passed" else None,
            maximum_repeated_sps=max(passed) if status=="passed" else None))
    good=[i for i,x in enumerate(by_rate) if x["status"]=="passed"]
    lower=by_rate[max(good)] if good else None
    upper=None
    if good and max(good)+1<len(by_rate):
        candidate=by_rate[max(good)+1]
        if candidate["status"]=="failed" and not any("passed" in x["results"] for x in by_rate[max(good)+1:]):
            upper=candidate
    return dict(levels=by_rate,stable=lower,adjacent_failure=upper)

def comparable(rows):
    if not rows:raise ValueError("no trials")
    for key in ("kernel","arch","cpu_count","mount","series","batch","panels","period_ms","workers","warm_seconds","varied","generator_sha256","seconds"):
        if rows[0].get(key) is None or any(r.get(key)!=rows[0][key] for r in rows):
            raise ValueError("incomparable runs: "+key)

def compare_switch(rows,minimum,repeats):
    """Compare CPU cost and latency at fixed demand with the same artifact."""
    comparable(rows)
    if any(r["engine"]!="zm" for r in rows):
        raise ValueError("only ZeroMetrics runs are valid for --switch")
    for key in ("server_sha256","offered"):
        if not rows[0].get(key) or any(r[key]!=rows[0][key] for r in rows):
            raise ValueError("different "+key)
    pairs=[]
    if len(rows)%2:raise ValueError("expected complete on/off pairs")
    for a,b in zip(rows[::2],rows[1::2]):
        if a["zerolang"]==b["zerolang"]:
            raise ValueError("run an enabled and disabled trial in each pair")
        on,off=(a,b) if a["zerolang"] else (b,a)
        pair=dict(on=on["name"],off=off["name"],enabled_first=a["zerolang"])
        if any(r["status"]!="passed" or r["seconds"]<minimum for r in (on,off)):
            pair["incomplete"]=True
        else:
            for k,r in (("on",on),("off",off)):
                pair[k+"_cpu_s_per_million"]=r["cpu"]["cpu_mean"]*1_000_000/r["measured_ack_sps"]
                pair[k+"_write_p99_ms"]=r["write"]["p99_ms"]
                pair[k+"_query_p99_ms"]=r["query"]["p99_ms"]
            pair["cpu_saving_fraction"]=1-pair["on_cpu_s_per_million"]/pair["off_cpu_s_per_million"]
        pairs.append(pair)
    complete=len(pairs)>=repeats and not any(p.get("incomplete") for p in pairs)
    result={"pairs":pairs,"offered":rows[0]["offered"],"status":"incomplete"}
    if complete:
        result["median_cpu_saving_fraction"]=median(p["cpu_saving_fraction"] for p in pairs)
        result["status"]="measured"
    return result

def compare(rows,minimum,repeats):
    comparable(rows)
    result={"min_seconds":minimum,"min_repetitions":repeats,"target":"strictly greater than 2.0","status":"incomplete"}
    for engine in ("vm","zm"):
        group=[r for r in rows if r["engine"]==engine]
        if not group:raise ValueError("missing trials for "+engine)
        if len({r["server_sha256"] for r in group})!=1 or not group[0]["server_sha256"]:
            raise ValueError("inconsistent executable for "+engine)
        result[engine]=classify(group,minimum,repeats)
    if all(result[k]["stable"] and result[k]["adjacent_failure"] for k in ("vm","zm")):
        zm=result["zm"]["stable"]["minimum_repeated_sps"]
        vm=result["vm"]["stable"]["maximum_repeated_sps"]
        result["stable_ratio"]=zm/vm
        # Require a margin even against the first failed VM offering.
        result["ratio_against_vm_failed_offer"]=zm/result["vm"]["adjacent_failure"]["rate"]
        result["status"]="passed" if result["ratio_against_vm_failed_offer"]>2 else "not established"
    return result

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("trials",type=Path,nargs="+")
    ap.add_argument("--output",type=Path,required=True)
    ap.add_argument("--seconds",type=int,default=300)
    ap.add_argument("--switch",action="store_true",help="compare paired zerolang on/off trials at one offered rate")
    ap.add_argument("--repetitions",type=int,default=2)
    a=ap.parse_args()
    if a.repetitions<2 or a.seconds<=0:ap.error("at least two runs and positive durations are required")
    if len(set(p.resolve() for p in a.trials))!=len(a.trials):ap.error("duplicate trials")
    rows=sorted((check(p,a.switch) for p in a.trials),key=lambda r:r["start"])
    if any(x["start"]+x["seconds"]>y["start"] for x,y in zip(rows,rows[1:])):
        raise ValueError("measurement windows overlap")
    operation=compare_switch if a.switch else compare
    result=operation(rows,a.seconds,a.repetitions)
    a.output.write_text(json.dumps({"verdict":result,"trials":rows},indent=2)+"\n")
    print(json.dumps(result,indent=2))
    if result["status"] not in ("passed","measured"):raise SystemExit(1)
if __name__=="__main__":main()
