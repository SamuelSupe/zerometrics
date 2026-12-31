#!/usr/bin/env python3
"""Reconcile client, storage, cgroup and external audit evidence for one trial."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import re
import struct

def read(path):
    with path.open() as f:return json.load(f)

def optional(path):
    return read(path) if path.is_file() and path.stat().st_size else {}

def pct(values,p):
    ordered=sorted(values)
    return ordered[max(0,math.ceil(len(values)*p)-1)] if ordered else None

def usage(rows,field):
    samples=[(r["time"],r[field]) for r in rows if r.get(field)]
    if not samples:return {}
    cpu=[(b["cpu_us"]-a["cpu_us"])/1e6/(tb-ta) for (ta,a),(tb,b) in zip(samples,samples[1:]) if tb>ta]
    first,last=samples[0][1],samples[-1][1]
    return dict(cpu_quota=last["cpu_max"],memory_limit=last["memory_max"],
        peak_bytes=max(s["peak"] for _,s in samples),max_anon=max(s["anon"] for _,s in samples),
        swap_bytes=max(s.get("swap",-1) for _,s in samples),
        cpu_mean=(last["cpu_us"]-first["cpu_us"])/1e6/(samples[-1][0]-samples[0][0]) if cpu else None,
        cpu_p95=pct(cpu,.95),cpu_max=pct(cpu,1),
        cpu_throttled_s=(last["throttled_us"]-first["throttled_us"])/1e6,
        io_delta={k:v-first.get("io",{}).get(k,0) for k,v in last.get("io",{}).items()})

def other_cpu(rows,count):
    """Estimate busy guest CPUs outside the two benchmark cgroups."""
    values=[]
    for a,b in zip(rows,rows[1:]):
        if not count or not all(s.get(k) for s in (a,b) for k in ("cpu","resources","generator")):
            continue
        diff=[y-x for x,y in zip(a["cpu"][:8],b["cpu"][:8])]
        dt=b["time"]-a["time"]
        if len(diff)<8 or sum(diff)<=0 or dt<=0:continue
        busy=count*(1-(diff[3]+diff[4])/sum(diff))
        bench=sum(b[k]["cpu_us"]-a[k]["cpu_us"] for k in ("resources","generator"))/1e6/dt
        values.append(max(0,busy-bench))
    if not values:return {}
    return {"mean":sum(values)/len(values),"p50":pct(values,.5),"p95":pct(values,.95),"intervals":len(values)}

def client_queue(root,rate,warm,duration,start,rows,cpus):
    series=[]
    previous=peak=None
    for line in (root/"client.log").read_text().splitlines():
        m=re.match(r"elapsed=([-0-9.]+)s? .*?ack=(\d+)",line)
        if not m:continue
        t=float(m[1])
        if 0<t<=duration:series.append((t,max(0,1000*(warm+t-int(m[2])/rate))))
        # The sender resets its maximum on each log tick. Exclude intervals
        # spanning warmup or the extra load leading up to a crash.
        wait=re.search(r"\bqueue_max_ms=(\d+(?:\.\d+)?)",line)
        if wait and previous is not None and 0<=previous<t<=duration:
            lag=float(wait[1])
            if peak is None or lag>peak[0]:
                peak=(lag,previous,t)
        previous=t
    if not series:return {}
    first=[v for t,v in series if t<=duration/4]
    last=[v for t,v in series if t>=duration*3/4]
    result=dict(observations=len(series),oldest_estimate_ms=max(v for _,v in series),
        first_quarter_median_ms=pct(first,.5),last_quarter_median_ms=pct(last,.5),
        last_observation_ms=series[-1][1])
    if peak:
        lag,lo,hi=peak
        window=dict(start_s=lo,end_s=hi,queue_max_ms=lag)
        # Sample times and log ticks have different phases. Report the
        # actual bounds of the overlapping telemetry, without interpolation.
        span=[i for i,(a,b) in enumerate(zip(rows,rows[1:]))
              if a["time"]<start+hi and b["time"]>start+lo]
        if span:
            nearby=rows[span[0]:span[-1]+2]
            window.update(sample_start_s=nearby[0]["time"]-start,sample_end_s=nearby[-1]["time"]-start,
                          other_guest_cpus_estimated=other_cpu(nearby,cpus))
        result["peak_complete_interval"]=window
    return result

def phases(rows,prefixes):
    """Keep both floors and medians. Periodic flushes naturally create peaks."""
    keys=sorted({k for r in rows for k in r if k.startswith(prefixes)})
    cuts=[len(rows)*i//4 for i in range(5)]
    result={}
    for k in keys:
        groups=[[s.get(k,0) for s in rows[a:b]] for a,b in zip(cuts,cuts[1:])]
        result[k]={"floors":[min(g,default=None) for g in groups],
                   "medians":[pct(g,.5) for g in groups],"tail":rows[-1].get(k)}
    return result

def confirmed(root,r):
    """Count a fixed wall-clock ACK window separately from the scheduled cohort."""
    path=root/"acked.bin"
    if not path.exists():return {}
    per_sec=r["pools"]//20
    start=(r["base_ms"]+r["warm"]*1000)*1000
    stop=start+r["seconds"]*1_000_000
    offset=r["warm"]*per_sec
    seen=bytearray(r["seconds"]*per_sec)
    window=300 if r["seconds"]==300 else 600
    waves=window//10
    span=window*per_sec
    intervals=[[] for _ in range(r["seconds"]//window)]
    wall_counts=Counter()
    duplicates=wall=latest=0
    warm_carry=inside=tail=boundary_mismatches=0
    with path.open("rb") as f:
        if f.read(8)!=b"ZMAC0001":raise ValueError("unsupported ledger")
        while buf:=f.read(32*16384):
            for seq,_,due,ack,_,_ in struct.iter_unpack("<IIqqII",buf):
                if start<=ack<stop:
                    wall+=1
                    wall_counts[(ack-start)//(window*1_000_000)]+=1
                    warm_carry+=seq<offset
                index=seq-offset
                boundary_mismatches+=(0<=index<len(seen))!=(start<=due<stop)
                if 0<=index<len(seen):
                    duplicates+=seen[index]
                    if not seen[index]:
                        # Count only the timed cohort here. A late warmup ACK
                        # must not conceal an equally late timed response.
                        inside+=start<=due<stop and start<=ack<stop
                        tail+=ack>=stop
                        if index//span<len(intervals):
                            intervals[index//span].append(ack-due)
                    seen[index]=1
                    latest=max(latest,ack)
    windows=[]
    for i,latencies in enumerate(intervals):
        if len(latencies)!=span:
            continue
        latencies.sort()
        rounds=r.get("dashboard_round_max_ms",[])[i*waves:(i+1)*waves]
        windows.append(dict(start_second=i*window,scheduled_points=len(latencies)*2000,
            wall_clock_points=wall_counts[i]*2000,
            p99_ms=latencies[math.ceil(len(latencies)*.99)-1]/1000,
            max_ms=latencies[-1]/1000,over_100ms=sum(t>100000 for t in latencies),
            query_max_ms=max(rounds) if len(rounds)==waves and all(rounds) else None))
    return dict(scheduled_ack_points=seen.count(1)*2000,duplicate_acks=duplicates,
                schedule_boundary_mismatches=boundary_mismatches,
                wall_clock_points=wall*2000,wall_clock_sps=wall*2000/r["seconds"],
                warmup_carry_points=warm_carry*2000,scheduled_after_stop_points=tail*2000,
                scheduled_wall_clock_points=inside*2000,scheduled_wall_clock_sps=inside*2000/r["seconds"],
                complete_ten_minute_windows=windows if window==600 else [],
                complete_five_minute_windows=windows if window==300 else [],
                last_completion_offset_ms=(latest-stop)/1000 if latest else None)

def summarize(root):
    r=read(root/"load.json")
    cmd=read(root/"commands.json")
    recovery=optional(root/"recovery.json")
    rows=[json.loads(row) for row in (root/"samples.jsonl").read_text().splitlines() if row]
    mixed="timed_samples" in r
    server=cmd["server"]
    vm=any("victoria-metrics" in Path(s).name for s in server)
    engine="vm" if vm else "zm"
    if vm:mode="async-1s" if "-inmemoryDataFlushInterval=1s" in server else "default"
    else:mode=server[server.index("--wal")+1] if "--wal" in server else "default"
    warm=r["warm"]
    if mixed:
        duration=r["seconds"]
        start=r["base_ms"]/1000+warm
        total=r["timed_samples"]
        series=r["pools"]*1000
        rate=series/10
        audit=optional(root/"audit.json")
    else:
        duration=r["duration"]
        start=r["measured_start_ms"]/1000
        series,rate,total=r["series"],r["offered"],r["samples"]
        audit=recovery.get("audit",{})
    live=[s for s in rows if start<=s["time"]<start+duration]
    if not live:raise ValueError(f"{root}: no telemetry in measurement interval")
    for sample in live:
        if vm:
            sample["unflushed_points"]=sample.get('vm_pending_rows{type="storage"}',0)
        else:
            sample["unflushed_points"]=max(0,sample["zerometrics_samples_recovered"]+
                sample["zerometrics_samples_inserted_total"]-sample["zerometrics_samples_durable"])
    def maxima(prefix,source=live):
        # The evidence bundle is compared byte-for-byte across Python processes.
        keys=sorted({k for s in source for k in s if k.startswith(prefix)})
        return {k:max(s[k] for s in source if k in s) for k in keys}
    workload=cmd.get("workload",[])
    panels=r.get("panels",int(workload[workload.index("-panels")+1]) if "-panels" in workload else 0)
    period=r.get("query_period_ms",10_000)
    expected_queries=panels*math.ceil(duration*1000/period)
    observed_query_time=max(duration, r.get("query_elapsed",duration))
    out=dict(name=root.name,engine=engine,mode=mode,workload="mixed" if mixed else "remote_write",
             start=start,seconds=duration,series=series,offered=rate,samples=total,
             measured_ack_sps=total/max(r["elapsed"],duration),
             read_qps=(r["query"]["attempts"]-r["query"].get("errors",r["query"].get("failures",0)))/observed_query_time,
             snapshot_count=len(live),write=r["write"],query=r["query"],warm_seconds=warm,elapsed=r["elapsed"],
             workers=r["workers"],batch=r.get("batch",2000),panels=panels,period_ms=period,
             version=cmd.get("version"),generator_sha256=cmd.get("generator_sha256"),server_sha256=cmd.get("server_sha256"),
             arch=cmd.get("arch"),cpu_count=cmd.get("cpu_count"),
             cpu=usage(live,"resources"),sender=usage(live,"generator"),
             disk_peak=max((x["disk"]["allocated"] for x in live if "disk" in x),default=None),
             mount=cmd.get("mount","unrecorded").split()[:2],
             client_backlog=client_queue(root,rate,warm,duration,start,rows,cmd.get("cpu_count")),audit=audit,
             probe=recovery.get("probe"),ready_s=recovery.get("ready_s"),drain=recovery.get("drain"),
             startup_s=recovery.get("startup_s",recovery.get("cold_ready_s")),kernel=cmd["kernel"],
             zerolang=bool(live[-1].get("zerometrics_zerolang_enabled",False)) if not vm else None)
    out["peak"]=maxima(("zerometrics_queue_requests","zerometrics_merge_pending","zerometrics_merge_oldest",
        "zerometrics_checkpoint_pending","zerometrics_wal_sync_max","zerometrics_wal_periodic","zerometrics_tier_eligible","zerometrics_tier_pending",
        "vm_active_merges","vm_pending_rows","vm_concurrent_insert_current"))
    if not vm:
        after=recovery.get("after_restart" if mixed else "after",{})
        out["index_recovered_series"]=after.get("zerometrics_index_recovered_series")
        out["kernel_calls"]=maxima("zerometrics_zerolang_calls_total")
        # Both generators only issue panel queries after warm-up. Read the
        # last pre-restart counter so the final burst is represented as well.
        if "zerometrics_range_cache_hits_total" in rows[-1]:
            out["range_cache_hits"]=rows[-1]["zerometrics_range_cache_hits_total"]
            out["range_cache_peak_bytes"]=max(s["zerometrics_range_cache_bytes"] for s in live)
        if "zerometrics_range_cache_shift_hits_total" in rows[-1]:
            out["range_cache_shift_hits"]=rows[-1]["zerometrics_range_cache_shift_hits_total"]
    out["host_load_p95"]=pct([s["load"][0] for s in live if s.get("load")],.95)
    out["other_guest_cpus_estimated"]=other_cpu(live,out["cpu_count"])
    out["by_quarter"]=phases(live,("unflushed_points","zerometrics_checkpoint_pending","zerometrics_queue_requests",
                         "zerometrics_merge_pending_bytes","zerometrics_merge_oldest_seconds","zerometrics_tier_eligible_windows"))
    if mixed:
        # Open backfill windows can be served directly from raw rows. Count
        # them separately from materializations already eligible for publication.
        out["tier_windows"]=phases(live,("zerometrics_tier_pending_windows","zerometrics_tier_windows","zerometrics_tier_eligible_windows"))
    out["write_bytes_per_second"]=r["write"].get("wire_bytes",r["write"].get("bytes",0))/duration
    out["rounds"]=len(r.get("dashboard_round_max_ms",[]))
    out["slowest_round_ms"]=max(r.get("dashboard_round_max_ms",[]),default=None)
    if len(live)>1:
        first,last=live[0],live[-1]
        if first.get("device") and last.get("device"):
            out["shared_device_delta"]={k:last["device"][k]-first["device"][k] for k in
                ("read_sectors","write_sectors","busy_ms","flush_ms","flush_ops") if k in last["device"]}
        if "zerometrics_wal_appended_bytes_total" in first:
            points=last["zerometrics_samples_inserted_total"]-first["zerometrics_samples_inserted_total"]
            out["wal_bytes_per_sample"]=(last["zerometrics_wal_appended_bytes_total"]-first["zerometrics_wal_appended_bytes_total"])/max(1,points)
        histogram="zerometrics_wal_sync_duration_seconds"
        if histogram+"_count" in first and histogram+"_count" in last:
            count=last[histogram+"_count"]-first[histogram+"_count"]
            within=histogram+'_bucket{le="0.1"}'
            out["wal_sync"]={"count":count,"over_100ms":count-(last[within]-first[within]),
                             "seconds":last[histogram+"_sum"]-first[histogram+"_sum"]}
    failed=[]
    missing=[]
    def require(ok,name):
        if not ok:failed.append(name)
    def evidence(ok,name):
        if not ok:missing.append(name)
    require(total==rate*duration and not r.get("stopped"),"incomplete write schedule")
    require(r["query"]["attempts"]==expected_queries,"incomplete query schedule")
    for name,limit in (("write",100),("query",2000)):
        obs=r[name]
        require(obs.get("errors",obs.get("failures",0))==0,name+" failures")
        require(obs["p99_ms"]<=limit,name+" p99")
    require(not any(maxima(("zerometrics_samples_duplicate_total","zerometrics_samples_rejected_total","zerometrics_queue_rejections_total",
            "zerometrics_storage_errors_total","zerometrics_query_errors_total","vm_rows_ignored_total","vm_rows_dropped_total")).values()),"server errors, drops or duplicates")
    cpu=out["cpu"]
    evidence(len(live)>=2 and cpu and out["sender"],"telemetry")
    evidence(out["disk_peak"] is not None,"allocated disk bytes")
    if cpu:
        require(cpu["cpu_quota"]=="800000 100000" and int(cpu["memory_limit"])==16*2**30,"resource limits")
        require(cpu["peak_bytes"]<=16*2**30 and cpu["swap_bytes"]<=0,"memory or swap")
        evidence(cpu["swap_bytes"]>=0,"swap accounting")
    q=out["client_backlog"]
    evidence(q.get("last_quarter_median_ms") is not None,"client backlog at end")
    if q.get("last_quarter_median_ms") is not None and q.get("first_quarter_median_ms") is not None:
        require(q["last_quarter_median_ms"]-q["first_quarter_median_ms"]<=100,"growing sender backlog")
    if out["sender"]:
        tx=out["sender"]
        require(tx["cpu_quota"]=="400000 100000" and int(tx["memory_limit"])==6*2**30,"sender limits")
        if tx["cpu_mean"] is not None:
            evidence(tx["cpu_mean"]<3.8 and tx["cpu_throttled_s"]<duration*.2,"sender CPU headroom")
    if len(live)>=12:
        for key,obs in out["by_quarter"].items():
            floors=obs["floors"]
            if all(a<b for a,b in zip(floors,floors[1:])) and key!="unflushed_points":
                require(False,"sustained backlog: "+key)
            # A moving sampling phase can change the floor of a periodic
            # flush queue without growing the queue beyond one cycle.
            if key=="unflushed_points":
                interval=5 if vm and mode=="default" else 1
                require(floors[-1]<=floors[0]+rate*interval,"growing unflushed queue")
    probe=recovery.get("probe",{})
    evidence(probe,"restart and read/write probe")
    if probe:
        require(probe["old_ok"] and probe["new_ok"],"recovery probe")
        if mixed:require(probe["read_write_s"]<=60,"recovery latency")
    if mixed:
        out["ledger"]=confirmed(root,r)
        evidence(out["ledger"],"client confirmation ledger")
        if out["ledger"]:
            require(out["ledger"]["scheduled_ack_points"]==total and not out["ledger"]["duplicate_acks"],"client ledger mismatch")
            require(not out["ledger"]["schedule_boundary_mismatches"],"batch number and deadline disagree at window boundary")
        out.update(late=r["timed_late"],protocols=r["protocols"],drain_s=recovery.get("drain_s"),
                   tiers=recovery.get("tiers"),before_kill_head=recovery.get("before_kill",{}).get("zerometrics_head_points"),
                   total_confirmed=r["total_confirmed"],uncertain_requests=r["uncertain_requests"],
                   resumed_s=recovery.get("to_resumed_load_s"),resumed_samples=recovery.get("recovered_load",{}).get("timed_samples"))
        counts=Counter()
        for key,obs in r["protocols"].items():
            counts[key.split("/")[0]]+=obs["attempts"]*2000
        require(counts=={k:rate*duration*p/100 for k,p in
            [("zm_v1_total",40),("zm_v2_total",40),("zm_otel_total",10),("zm_delta_total",9),("zm_latency",1)]},"protocol split")
        require(r["timed_late"]*1000==total,"late ratio")
        require(live[-1]["zerometrics_series"]==series,"active series")
        standard=series==10_000_000 and rate==1_000_000
        headroom=series>10_000_000 and rate>1_000_000 and mode=="sync"
        out["mixed_profile"]="headroom" if headroom else "standard" if standard else "diagnostic"
        evidence((standard or headroom) and (duration==300 or duration>=600) and panels==50,"full scale 5-minute run")
        if headroom and out["ledger"] and not recovery.get("interrupted"):
            # Above-target demand is only useful if we also clear the target
            # without warmup responses or a rounded completion rate.
            require(out["ledger"]["scheduled_wall_clock_sps"]>1_000_000 and
                    out["measured_ack_sps"]>1_000_000,"insufficient sustained headroom")
        if recovery.get("interrupted"):
            out["interrupted"]=True
            # Never divide a partial load by the full requested duration.
            out["ledger"]["wall_clock_sps"]=None
            out["ledger"]["scheduled_wall_clock_sps"]=None
            out["measured_ack_sps"]=out["read_qps"]=None
            evidence(False,"interrupted before planned end")
        evidence(recovery.get("before_kill"),"abrupt restart")
        if recovery.get("before_kill"):
            before=recovery["before_kill"]
            out["durable_before_kill"]=before["zerometrics_samples_durable"]-before["zerometrics_samples_recovered"]
            out["visible_before_kill"]=before["zerometrics_samples_inserted_total"]
            if mode=="sync":
                if recovery.get("interrupted"):
                    # An unscheduled stop may lack a final sample between
                    # the last ACK and process exit. The offline audit still
                    # checks every ACK, including those after the last poll.
                    evidence(out["durable_before_kill"]>=r["total_confirmed"],"sync progress through last ACK")
                else:
                    require(out["durable_before_kill"]>=rate*warm+total,"incomplete sync durability before crash")
        evidence(recovery.get("recovered_load"),"resumed ingestion")
        if recovery.get("recovered_load"):
            resumed=recovery["recovered_load"]
            require(resumed["timed_samples"]==rate*resumed["seconds"] and not resumed["write"]["errors"],"resume at full rate")
        evidence(recovery.get("drain_s") is not None,"background drain")
        if recovery.get("drain_s") is not None:
            require(not recovery["tiers"]["failures"] and not recovery["tiers"]["lastError"] and not any(t["pending_windows"] for t in recovery["tiers"]["tiers"])
                    and not recovery["final"]["zerometrics_merge_pending_bytes"],"tier or merge backlog")
        evidence(audit,"full post-recovery audit")
        if audit:
            require(audit["expected_seed"]==audit["verified_seed"] and not audit["unexpected"],"seed mismatch or unexpected samples")
            if audit.get("first_missing_ack_us") and recovery.get("killed_ms"):
                out["missing_ack_ms_before_kill"]={edge:recovery["killed_ms"]-audit[edge+"_missing_ack_us"]/1000
                                                 for edge in ("first","last")}
            require(audit["acknowledged"]==r["total_confirmed"]+(out["resumed_samples"] or 0),"ack ledger coverage")
            require(audit["verified_acknowledged"]==audit["acknowledged"] and audit["missing"]==0,"missing acknowledged samples")
            if r["total_confirmed"]:
                out["survival_fraction"]=audit["verified_acknowledged"]/audit["acknowledged"]
    else:
        prepared=r.get("prepared","-prepare" in workload)
        expected=r["ack_including_warm"]+int(prepared)*series+panels*1000*r.get("panel_seed",405 if r.get("round")==406 else 0)
        out.update(expected_including_history=expected,dense=r.get("dense"),varied=r.get("varied",False),restart=recovery.get("restart"),
                   prepared=prepared,panel_seed=r.get("panel_seed"))
        evidence(r.get("dense"),"full panel history and oracle")
        expected_series=series+r.get("new_series_including_warm",0)
        out.update(churn_every=r.get("churn_every",0),expected_series=expected_series)
        if out["churn_every"]:
            require(expected_series>series,"no label changes")
        evidence(audit.get("series_checked")==expected_series,"all-series counts")
        if audit:
            require(audit["bad_pools"]==0,"incorrect series counts")
            if audit["series_checked"]==expected_series:
                require(audit["expected_points"]==expected,"expected samples mismatch")
        if recovery.get("restart")!="crash":
            evidence(recovery.get("drain"),"post-run flush and drain")
            if recovery.get("drain"):require(recovery["drain"]["drained"],"undrained background work")
        if prepared and not r.get("stopped"):
            final=rows[-1]
            count=final.get("vm_rows_added_to_storage_total" if vm else "zerometrics_samples_inserted_total")
            out["inserted_before_stop"]=count
            if not vm:
                require(final.get("zerometrics_series")==expected_series,"registered series count")
            if recovery.get("restart")!="crash":require(count==expected,"inserted sample count")
    out["failed"]=failed
    out["missing"]=missing
    out["status"]="failed" if failed else "incomplete" if missing else "passed"
    if out.get("interrupted"):
        out["status"]="interrupted"
    return out

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("trials",type=Path,nargs="+")
    ap.add_argument("--output",type=Path)
    ap.add_argument("--require-pass",action="store_true")
    a=ap.parse_args()
    results=[]
    for folder in a.trials:
        r=summarize(folder)
        rate=r["measured_ack_sps"]
        print(folder.name,r["status"],r.get("mixed_profile",r["workload"]),"sps",round(rate) if rate is not None else "incomplete","write p99",r["write"]["p99_ms"],
              "query p99",r["query"]["p99_ms"],"failed",r["failed"],"missing",r["missing"])
        results.append(r)
    if a.output:a.output.write_text(json.dumps(results,indent=2,ensure_ascii=False)+"\n")
    if a.require_pass and any(r["status"]!="passed" for r in results):raise SystemExit(1)
if __name__=="__main__":main()
