"""Single-node lease election and cluster read-time collector projection."""
import argparse
import concurrent.futures
from pathlib import Path
import tempfile
import time

from multi import Cluster, control, get, raw, single, values
from e2e import field, series, sample

POLICY=dict(cluster_label="group",replica_label="source",failover_timeout="500ms",max_clusters=2)
TENANTS=[dict(id="101",name="primary",ha=POLICY),
         dict(id="202",name="durable",ha=dict(POLICY,failover_timeout="60s"),quotas=dict(registered_series=1)),
         dict(id="303",name="normal")]


def payload(replica,t,v,group="alpha"):
    return series({"__name__":"collected","source":replica,"group":group},[(t,v)])


def v2(w,tenant,replica,t,v):
    symbols=["","__name__","collected","group","alpha","source",replica]
    data=b"".join(field(4,s) for s in symbols)
    data+=field(5,field(1,bytes([1,2,3,4,5,6]))+field(2,sample(t,v)))
    return raw(w,tenant,data,proto="io.prometheus.write.v2.Request")


def exercise(w,q,t):
    a,b=w
    assert raw(a,"101",payload("a",t,1))[0]==204
    mixed=payload("b",t+5,50)+payload("b",t+5,9,"beta")+series({"__name__":"other"},[(t,8)])
    code,h,_=raw(b,"101",mixed)
    assert code==204 and h["x-zerometrics-ha-dropped"]=="1",(code,h)
    assert raw(b,"101",payload("c",t,1,"limit"))[0]==429
    assert raw(a,"101",payload("a",t+1000,2))[0]==204
    points=values(q,"101",'collected{group="alpha"}[1m]',time=t/1000+2)
    assert len(points)==1 and points[0]["metric"]=={"__name__":"collected","group":"alpha"}
    assert [v for _,v in points[0]["values"]]==["1","2"]
    assert values(q,"101","other",time=t/1000+2)[0]["value"][1]=="8"
    assert len(values(q,"101","collected",time=t/1000+2))==2
    time.sleep(.55)
    start=time.monotonic()
    code,h,_=v2(b,"101","b",t+2000,3)
    written="X-Prometheus-Remote-Write-Samples-Written"
    assert code==204 and h.get(written)=="1",(code,h.get(written))
    ack=time.monotonic()
    code,h,_=v2(a,"101","a",t+2222,100)
    dropped=h.get("x-zerometrics-ha-dropped")
    assert code==204 and h.get(written)=="0" and dropped=="1",dict(
        status=code,written=h.get(written),dropped=dropped,lease=POLICY["failover_timeout"],
        takeover_seconds=ack-start,total_seconds=time.monotonic()-start)
    assert values(q,"101",'sum(count_over_time(collected{group="alpha"}[1m]))',time=t/1000+3)[0]["value"][1]=="3"
    ledger=get(q,"101","status/usage")["ledger"]
    assert ledger["haFailoversTotal"]==1 and ledger["haDroppedSamplesTotal"]==2,ledger
    # The same pair is retained for tenants that did not enable HA.
    assert raw(a,"303",payload("a",t,1)+payload("b",t,2))[0]==204
    assert {v["metric"]["source"] for v in values(q,"303","collected",time=t/1000)}=={"a","b"}
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        done=[pool.submit(raw,base,"202",payload(replica,t+i,i+9)) for i,(base,replica) in enumerate(zip(w,("a","b")))]
        results=[job.result() for job in done]
    assert [r[0] for r in results]==[204,204],results
    keep=[i for i,r in enumerate(results) if "x-zerometrics-ha-dropped" not in r[1]]
    assert len(keep)==1,results
    return keep[0]


def recovered(w,q,t,keep):
    loser=("b","a")[keep]
    assert raw(w,"202",payload(loser,t+1000,11))[1]["x-zerometrics-ha-dropped"]=="1"
    result=values(q,"202","collected[1m]",time=t/1000+2)
    assert len(result)==1 and result[0]["values"]==[[(t+keep)/1000,str(keep+9)]],result
    assert get(q,"202","status/usage")["ledger"]["haDroppedSamplesTotal"]==2
    control(q,"404","create",0,status=400,tenant=dict(id="404",name="invalid",ha=dict(POLICY,cluster_label="source")))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    binary=parser.parse_args().binary
    t=int(time.time()-10)*1000
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        with single(binary,root,tenants=TENANTS) as (p,q,_):
            chosen=exercise([q,q],q,t)
            p.kill()
            p.wait()
        with single(binary,root,tenants=TENANTS) as (_,q,_):
            recovered(q,q,t,chosen)
        print("standalone HA race, v1 and v2 failover, mixed batches and durable election passed")
        with Cluster(binary,root/"cluster",shards=2,slots=4) as c:
            c.cfg["tenants"] = [
                dict(id="101",name="primary",ha=dict(cluster_label="group",replica_label="source",
                     dedup_window="500ms"),policy=dict(backfill_window="15s",raw_retention="90s",
                     tiers=[dict(name="short",interval="2s",retention="5m",rules=[
                            dict(metric="collected",kind="gauge",group_by=["group"],stats=["sum","count"])])])),
                dict(id="303",name="normal")]
            c.cfg["cluster_id"]="ha"
            c.config()
            c.launch()
            a,b=[c.urls[n] for n in c.inserts]
            end=(int(time.time())//2-1)*2000
            t=end-2000
            # The second source arrives first. An HA group may span several
            # physical dictionary pages. Keep points of one chosen stream.
            first=payload("b",t+50,80)+payload("b",t+150,90)+payload("b",t+600,3)
            first+=payload("b",t+1100,100)+payload("b",t+1500,4)
            assert raw(b,"101",first)[0]==204
            filler=b"".join(series({"__name__":"outside","id":str(i)},[(t,1)]) for i in range(4200))
            assert raw(a,"101",filler)[0]==204
            second=payload("a",t+50,1)+payload("a",t+260,2)+payload("a",t+610,300)
            assert raw(a,"101",second)[0]==204
            code,h,_=v2(b,"101","a",t+1000,5)
            assert code==204 and h.get("X-Prometheus-Remote-Write-Samples-Written")=="1"
            # No group label means no HA projection.
            assert raw(a,"101",series({"__name__":"ungrouped","source":"a"},[(t,9)]))[0]==204
            assert raw(b,"303",first+second)[0]==204

            def check_cluster():
                for name in c.selects:
                    q=c.urls[name]
                    def read(expr,tenant="101"):
                        return values(q,tenant,expr,time=end/1000)
                    got=read("collected[4s]")
                    assert len(got)==1 and got[0]["metric"]=={"__name__":"collected","group":"alpha"},got
                    expected=[[(t+dt)/1000,str(v)] for dt,v in [(50,1),(260,2),(600,3),(1000,5),(1500,4)]]
                    assert got[0]["values"]==expected,got
                    # A selector beginning after the winner's first point
                    # cannot admit another stream within the same bucket.
                    assert read("collected[1880ms]")[0]["values"]==expected[1:]
                    assert not read('collected{source=~".+"}')
                    assert read('collected{source=""}')[0]["value"][1]=="4"
                    assert read('ungrouped{source="a"}')[0]["metric"]["source"]=="a"
                    assert read("sum(count_over_time(collected[4s]))")[0]["value"][1]=="5"
                    assert read("collected:zm:short:count")[0]["value"][1]=="5"
                    assert read("collected:zm:short:sum")[0]["value"][1]=="15"
                    assert {m["metric"]["source"] for m in read("collected","303")}=={"a","b"}
                    keys=get(q,"101","series",**{"match[]":"collected"})
                    assert keys==[{"__name__":"collected","group":"alpha"}],keys
            check_cluster()
            c.admin("repair")
            c.admin("checkpoint")
            for n in c.stores:
                c.stop(n,kill=True)
            for n in c.stores:
                c.start(n)
            c.wait()
            check_cluster()
            # Force the sealed-window reader to re-use the same projection.
            time.sleep(max(0,end/1000+16-time.time()))
            c.admin("checkpoint")
            check_cluster()
            print("cluster HA arrival order, window edges, metadata labels, seal, recovery and isolation passed")
