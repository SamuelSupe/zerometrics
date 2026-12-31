"""Independent protocol checks for the fixed-cardinality Remote Write workload."""
from concurrent.futures import ThreadPoolExecutor
import time
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tests"))
from e2e import query, write, series


def expected_value(report, series_id, rounds):
    if report.get("dense") or report.get("continued_counter"):
        elapsed=(rounds-1)*report["series"]*1000//report["offered"]
        t=elapsed+5_000_000
        value=(series_id%1000+1)*1_000_000+t*(series_id%10+1)
        if report.get("varied"):
            key=series_id//20*10+series_id%10
            h=(t^(key*0x9e3779b9))&0xffffffff
            h=((h^(h>>13))*0x85ebca6b)&0xffffffff
            value+=((h^(h>>16))&255)*(1 if series_id%20<10 else -1)
        return value
    return (series_id%1000+1)*1024+report["round"]+rounds


def bounds(report, series_id):
    batches=report["ack_including_warm"]
    rounds,partial=divmod(batches,report["series"])
    rounds+=int(series_id<partial)
    assert rounds>0
    at=report["start_ms"]+(rounds-1)*report["series"]*1000//report["offered"]
    value=expected_value(report,series_id,rounds)
    return at,value,rounds

def pool_shape(report, pool, panels, rounds):
    """Number of distinct generations and points per series in this pool."""
    batch=report["batch"]
    j=pool*1000//batch
    churn=report.get("churn_every",0)
    if churn and j*batch>=panels*1000 and (j+1)%churn==0:
        return (rounds+1,1)
    seed=report["round"]
    history=report.get("panel_seed",405 if seed==406 else 0)
    return (1,rounds+int(seed>0)+int(report.get("continued_counter", False))+history*int(pool<panels))


def retry(f,timeout=65):
    begin=time.monotonic()
    while True:
        if f():return True
        if time.monotonic()-begin>=timeout:return False
        time.sleep(.05)


def probe(base,report,started,*,auth=True):
    # Check a sample with a known value before issuing any new writes.
    old_time,_,rounds=bounds(report,0)
    expected=expected_value(report,0,max(1,rounds-1))
    sample_time=report["start_ms"]+max(0,rounds-2)*report["series"]*1000//report["offered"]
    def old():
        result=query(base,'zm_http_requests_total{pool="0",instance="host-0"}',sample_time/1000+0.0005,auth=auth)
        return len(result)==1 and float(result[0]["value"][1])==expected
    restored=retry(old)
    read=time.monotonic()-started
    now=int(time.time()*1000)
    payload=series({"__name__":"zm_recovery_probe"},[(now,37.)])
    status,_,_=write(base,payload,auth=auth)
    def new():
        result=query(base,"zm_recovery_probe",now/1000+1,auth=auth)
        return len(result)==1 and float(result[0]["value"][1])==37
    ack=status//100==2
    return dict(old_read_s=read,old_ok=restored,new_accepted=ack,new_ok=ack and retry(new),read_write_s=time.monotonic()-started)


def audit(base,report,panels,num,*,auth=True):
    """Verify the expected per-series count, including partial last rounds and seed data."""
    started=time.monotonic()
    series=report["series"]
    if report["batch"]%1000 or series%1000:raise ValueError("audit requires pool-aligned batches")
    n=series//1000
    if num=="all":pools=list(range(n))
    else:
        k=min(n,int(num))
        if not k:return None
        pools=sorted(set([0,n-1]+[(i*n)//k for i in range(k)]))
    def check(pool):
        at,_,rounds=bounds(report,pool*1000)
        generations,count=pool_shape(report,pool,panels,rounds)
        # Compare each raw series separately in PromQL before counting matches.
        # The query end is explicit to avoid the different default latency offsets.
        expr='count(count_over_time(zm_http_requests_total{pool="'+str(pool)+'"}[12h]) == '+str(count)+')'
        result=query(base,expr,at/1000+1,auth=auth)
        good=int(float(result[0]["value"][1])) if result else 0
        missing=extra=0
        if good!=1000*generations:
            # Count losses separately from excess samples. A duplicate on one
            # stream must never compensate for a lost point on another one.
            for generation in range(generations):
                matcher=',generation="'+str(generation or "")+'"' if generations>1 else ""
                expr='count_over_time(zm_http_requests_total{pool="'+str(pool)+'"'+matcher+'}[12h])'
                rows=query(base,expr,at/1000+1,auth=auth)
                observed={r["metric"]["instance"]:int(float(r["value"][1])) for r in rows}
                if len(rows)!=len(observed):raise ValueError(f"duplicate instance for pool {pool}")
                for i in range(1000):
                    delta=observed.pop(f"host-{i}",0)-count
                    missing+=max(0,-delta)
                    extra+=max(0,delta)
                extra+=sum(observed.values())
        return pool,count,good,missing,extra,1000*generations
    with ThreadPoolExecutor(max_workers=3) as jobs:
        results=list(jobs.map(check,pools))
    bad=[dict(pool=p,count=c,matching=g,series=n,missing=m,extra=e) for p,c,g,m,e,n in results if g!=n]
    expected=sum(r[1]*r[5] for r in results)
    missing=sum(r[3] for r in results)
    extra=sum(r[4] for r in results)
    return dict(pools=len(pools),total_pools=n,series_checked=sum(r[5] for r in results),series_matching=sum(r[2] for r in results),
                expected_points=expected,observed_points=expected-missing+extra,missing=missing,extra=extra,
                bad_pools=len(bad),examples=bad[:20],seconds=time.monotonic()-started)
