"""OpenDAL raw-page round trips, per-volume isolation and crash boundaries."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time

from e2e import http, query, series
from multi import Cluster, control, eventually, get, otlp, raw, request, single, tenancy, values
from objects import minio, settings, status
from tenant_backup import restore


def config(root,store):
    cfg=settings(store,ids=["101"])
    cfg["node_resources"]["backup_dir"]=str(root/"backup")
    cfg["tenants"][0]["policy"]=dict(backfill_window="3s",raw_retention="0s",
                                      raw_storage=dict(type="object",evict_after="3s"))
    return cfg


def write_all(w):
    t=int(time.time()*1000)-1400
    n=64
    data=b"".join(series({"__name__":"archived","instance":str(i)},
        [(t+10*j,i+j) for j in range(100)]) for i in range(n))
    assert raw(w,"101",data)[0]==204
    for msg in [otlp.exponential(t*10**6,2),otlp.delta(t*10**6,7)]:
        assert otlp.push(w,msg)==0
    return t


def verify(q,t,tenant="101",epoch=1):
    def read(expr):
        return values(q,tenant,expr,epoch,time=(t+1000)/1000)[0]["value"][1]
    assert read("sum(archived)")=="8352"
    assert read("sum(count_over_time(archived[3s]))")=="6400"
    assert read("zm_delta_total")=="7"
    assert read("histogram_sum(zm_latency)")=="3"
    shape=get(q,tenant,"query_range",epoch,query='archived{instance="10"}',start=t/1000,end=(t+990)/1000,step=".01")
    assert [float(p[1]) for p in shape["result"][0]["values"]]==list(range(10,110))


def archived(q):
    s=status(q)
    return all(row["raw"]["remoteOnly"]>0 and row["raw"]["localBytes"]==0 and
               not row["pendingUpload"] for shard in s.get("shards",[s])
               for row in shard.get("replicas", [shard]))


def test_local(binary,root,store):
    cfg=config(root,store)
    cfg["checkpoint_interval"]="200ms"
    with single(binary,root,**cfg) as (p,q,_):
        t=write_all(q)
        verify(q,t)
        eventually(lambda:archived(q),15)
        verify(q,t)
        assert status(q)["downloadedBytes"]>0,status(q)
        p.kill()
        p.wait()
    shutil.rmtree(root/"node/object-cache-v3",ignore_errors=True)
    with single(binary,root,**cfg) as (_,q,_):
        verify(q,t)
        assert status(q)["downloadedBytes"]>0
        response=control(q,"101","backup",1)
        target=dict(cfg["tenants"][0],id="303",name="copy")
        restore(q,target,response["backup_id"],tenancy.bearer("101",scope="export"))
        verify(q,t,"303",2)
        print("raw objects, immutable indexes, no-cache startup and independent tenant backup passed")


def test_cluster(binary,root,store):
    with Cluster(binary,root,shards=1,slots=1) as c:
        c.cfg.update(config(root,store))
        alternate = dict(store, root=store["root"] + "-separate")
        c.cfg["storage"][1]["object_stores"]={"cold":alternate}
        c.cfg["tenants"].append(dict(id="202",name="unchanged"))
        c.config()
        c.launch()
        q,w=c.urls[c.selects[0]],c.urls[c.inserts[0]]
        t=write_all(w)
        verify(q,t)
        eventually(lambda:archived(q),20)
        for shard in status(q)["shards"]:
            assert shard["replicaCount"]==3
            assert {r["node"] for r in shard["replicas"]}==set(c.stores)
            assert all(r["shard"] == shard["shard"] for r in shard["replicas"])
        def paths(n):
            base=Path((alternate if n==c.nodes[1] else store)["root"])
            return list((base/c.cfg["cluster_id"]/"nodes"/n).glob("tenants/101/shards/*/raw/**/*.zms"))
        if store["service"]=="fs":
            eventually(lambda:all(paths(n) for n in c.nodes))
            assert len({p.name for n in c.nodes for p in paths(n)})>=3
        c.admin("checkpoint")
        verify(q,t)
        for n in c.nodes:
            c.stop(n,kill=True)
            shutil.rmtree(root/n/"object-cache-v3",ignore_errors=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
        if store["service"]=="fs":
            for n in c.nodes:
                assert not list((root/n/"working").glob("**/part-*.zms")),n
            # A broken immutable block is never converted to an empty row.
            n=c.nodes[0]
            prior=paths(n)
            unaffected={p:p.read_bytes() for host in c.nodes[1:] for p in paths(host)}
            # Warm data must not mask a failed inspection. A temporary I/O
            # error cannot authorize replacing this volume or retiring objects.
            verify(q,t)
            path=prior[0]
            saved=path.with_suffix(".saved")
            path.rename(saved)
            try:
                path.symlink_to(path.name)
                failure=c.admin("repair",check=False)
                assert failure.returncode and "deferred" in failure.stderr, failure
                assert c.status(n)["pending_deletes"]==0
            finally:
                path.unlink(missing_ok=True)
                saved.rename(path)
            assert json.loads(c.admin("repair").stdout)["repaired"]==0
            print("unavailable inspection deferred without rewriting or retiring an object")
            c.stop(n,kill=True)
            shutil.rmtree(root/n/"object-cache-v3",ignore_errors=True)
            c.start(n)
            c.ready(n)
            for p in prior:
                data=p.read_bytes()
                p.write_bytes(bytes([data[0]^2])+data[1:])
            verify(q,t)
            c.stop(c.nodes[1],kill=True)
            result=http(q+"/api/v1/query?query=archived&time="+str((t+1000)/1000))
            assert result[0]==503,result
            c.start(c.nodes[1])
            c.ready(c.nodes[1])
            state=c.admin("repair")
            print("cold damage",state.stdout.strip())
            assert json.loads(state.stdout)["repaired"]==1
            c.stop(n,kill=True)
            c.start(n)
            c.ready(n)
            eventually(lambda:not any(p.exists() for p in prior) and paths(n),10)
            assert all(p.read_bytes()==data for p,data in unaffected.items())
            eventually(lambda:c.status(n)["pending_deletes"]==0)
            print("atomic retirement of superseded raw objects survived restart")
            verify(q,t)
        verify(q,t)
        backup = root / "verified"
        digest = json.loads(c.admin("backup","--archive",backup).stdout)["sha256"]
        assert json.loads(c.admin("verify","--archive",backup,"--digest",digest).stdout)["verified"]
        # Move each node to its next binding version, retaining access
        # to files referenced by the preceding immutable manifest.
        tenant = c.cfg["tenants"][0]
        tenant.update(policy_version=2, auth_epoch=2)
        override = c.cfg["storage"][1]["object_stores"]
        override["cold"] = dict(alternate,root=alternate["root"]+"-moved")
        assert c.sign(root/"relocated.yaml",c.path,check=False).returncode
        override["cold"] = dict(alternate,root=alternate["root"]+"-v2",version=2,previous=[alternate])
        c.cfg["object_stores"]["cold"] = dict(store,root=store["root"]+"-v2",version=2,previous=[store])
        c.publish(c.candidate("rotate"))
        verify(q,t,epoch=2)
        for n in c.nodes:
            c.stop(n,kill=True)
            c.start(n)
            c.ready(n)
        verify(q,t,epoch=2)
        until=int(time.time()+2)*1000
        tenant.update(auth_epoch=3, delete_after=until)
        c.publish(c.candidate("remove"))
        assert read_denied(q,t)
        eventually(lambda:"awaiting_purge" in get(q,"101","status/deletion",3)["blockers"])
        tenant.update(auth_epoch=4, purge=True)
        c.publish(c.candidate("purge"))
        eventually(lambda:get(q,"101","status/deletion",4)["physicalComplete"],30)
        if store["service"]=="fs":
            assert not any(paths(n) for n in c.nodes)
        assert values(q,"202","1")[1]=="1"
        c.publish(c.candidate("renew"))
        assert get(q,"101","status/deletion",4)["physicalComplete"]
        del tenant["delete_after"]
        del tenant["purge"]
        tenant["auth_epoch"]=5
        assert c.sign(root/"reused.yaml",c.path,check=False).returncode
        print("per-node raw stores, version rotation, cold backup, reclamation and permanent tombstone passed")


def read_denied(q,t):
    return request(q, "/api/v1/query?query=archived&time="+str(t/1000), "101", epoch=3)[0] == 403


def rollup(binary,root,store):
    # Each flush is eligible for independent eviction. A counter needs the
    # predecessor in the first part even after it moves to object storage.
    cfg=settings(store,ids=["101"])
    cfg["node_resources"]["archive_block_kib"]=128
    remote=dict(type="object",evict_after="12s")
    cfg["tenants"][0].update(quotas=dict(cold_read_requests=512),policy=dict(
        backfill_window="12s",raw_retention="1d",raw_storage=remote,
        tiers=[dict(name="short",interval="4s",retention="5m",storage=remote,
                    rules=[dict(metric="arch_total",kind="counter",stats=["increase","last"])])]))
    n=4096
    with Cluster(binary,root,shards=4,slots=4,mode="all") as c:
        c.cfg.update(cfg)
        c.config()
        c.launch()
        w,q=c.urls[c.inserts[0]],c.urls[c.selects[0]]
        end=int(time.time())//4*4000
        for stamp,offset in [(end-3000,1),(end,8)]:
            data=b"".join(series({"__name__":"arch_total","instance":str(i)},
                                   [(stamp,i+offset)]) for i in range(n))
            code,_,body=raw(w,"101",data)
            assert code==204,(code,body[:300])
            c.admin("checkpoint")

        def copies():
            shards=status(q)["shards"]
            assert len(shards)==4 and all(len(s["replicas"])==3 for s in shards)
            return [r for s in shards for r in s["replicas"]]

        def sealed():
            return all(r["raw"]["remoteOnly"]>=2 and r["tiers"][0]["remoteOnly"]>=2
                       and not r["pendingUpload"] for r in copies())

        eventually(sealed,35)
        first=copies()
        assert all(r["requests"]==r["downloadedBytes"]==r["approvedRequests"]==0 for r in first)
        assert sum(r["maintenanceRequests"] for r in first)>0
        def check(expr,at,total):
            rows=values(q,"101",expr,time=at/1000)
            assert len(rows)==1 and float(rows[0]["value"][1])==total,(expr,rows[:2])
        check("sum(last_over_time(arch_total[4s]))",end+3000,n*(n-1)//2+8*n)
        # The first remote scan must cover all four slots without bypassing
        # the I/O queue or charging other tenants for the reads.
        def cold_scans(node):
            code,_,body=request(c.urls[node],"/metrics","101")
            assert code==200,code
            return sum(int(line.split()[1]) for line in body.splitlines()
                       if line.startswith(b"zerometrics_cold_window_scans_total "))
        assert sum(map(cold_scans,c.stores))>=4
        check("sum(arch_total:zm:short:increase)",end+4000,7*n)

        def accounted():
            rows=copies()
            ledger=get(q,"101","status/usage")["ledger"]
            for actual,approved,charged in (("requests","approvedRequests","chargedRequestsTotal"),
                                            ("downloadedBytes","approvedBytes","chargedColdBytesTotal")):
                if not 0<sum(r[actual] for r in rows)==sum(r[approved] for r in rows)==ledger[charged]:
                    return False
            return all(r["inFlightReads"]==0 for r in rows)
        eventually(accounted,10)
        # Leave both archive commits in the WAL suffix. Replaying the second
        # window must fetch its predecessor from the first remote raw part.
        for node in c.stores:
            c.stop(node,kill=True)
            shutil.rmtree(root/node/"object-cache-v3",ignore_errors=True)
        for node in c.stores:
            c.start(node)
        c.wait()
        eventually(sealed,15)
        check("sum(last_over_time(arch_total[4s]))",end+3000,n*(n-1)//2+8*n)
        check("sum(arch_total:zm:short:increase)",end+4000,7*n)
        print("RF3 sealed raw and counter predecessor, maintenance isolation and exact cold billing passed")


def crash(binary,root,store):
    cfg=config(root,store)
    cfg["checkpoint_interval"]="100ms"
    stage="raw_after_upload"
    os.environ["ZM_TEST_KILL_AT"]=stage
    try:
        with single(binary,root,**cfg) as (p,q,_):
            t=write_all(q)
            assert p.wait(timeout=18)==-9
    finally:
        os.environ.pop("ZM_TEST_KILL_AT")
    with single(binary,root,**cfg) as (_,q,_):
        verify(q,t)
        eventually(lambda:archived(q))
        eventually(lambda:status(q)["retired"]==0)
        verify(q,t)
        print("interrupted raw upload recovered from the local copy and orphan retired")


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    ap.add_argument("--work-dir",type=Path)
    ap.add_argument("--minio",action="store_true")
    ap.add_argument("--only",choices=["cluster","local","rollup","crash"])
    args=ap.parse_args()
    with contextlib.ExitStack() as ctx:
        root=args.work_dir or Path(ctx.enter_context(tempfile.TemporaryDirectory()))
        root.mkdir(exist_ok=True,parents=True)
        s3=ctx.enter_context(minio(root)) if args.minio else None
        for name,fn in (("local",test_local),("cluster",test_cluster),("rollup",rollup),("crash",crash)):
            if not args.only or name==args.only:
                path=root/name
                path.mkdir()
                store=dict(s3,root="raw/"+name) if s3 else dict(service="fs",root=str(path/"bucket"))
                fn(args.binary,path,store)
