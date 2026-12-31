"""The two tenants deliberately share a shard, local IDs, labels and timestamps."""
import argparse
import concurrent.futures
import contextlib
from http.client import HTTPConnection
import json
from pathlib import Path
import sys
import tempfile
import time
from urllib.parse import urlencode, urlparse

from e2e import field, http, loopback_addrs, port, process, sample, series, snappy_literal, wait_ready
import otlp
import tenancy

sys.path.insert(0, str(Path(__file__).parent / "cluster"))
from cluster import Cluster, eventually  # noqa: E402


def request(base, path, tenant, data=None, epoch=1, scope=tenancy.SCOPES, **kw):
    h = tenancy.headers(tenant, epoch, scope)
    h.update(kw)
    return http(base + path, data, h, auth=False, timeout=25)


def get(base, tenant, path, epoch=1, **kw):
    code, _, data = request(base, "/api/v1/"+path+"?"+urlencode(kw), tenant, epoch=epoch)
    assert code == 200, (code, path, data[:350])
    return json.loads(data)["data"]


def values(q, tenant, expr, epoch=1, **kw):
    return get(q, tenant, "query", epoch=epoch, query=expr, **kw)["result"]


def write(w, tenant, samples, epoch=1, v2=False):
    if v2:
        proto = "io.prometheus.write.v2.Request"
        data = b"".join(field(4, s) for s in ("", "__name__", "same", "tenant_id", "business"))
        data += field(5, field(1, b"\x01\x02\x03\x04") + b"".join(field(2, sample(t, v)) for t, v in samples))
    else:
        proto = "prometheus.WriteRequest"
        data = series({"__name__":"same","tenant_id":"business"}, samples)
    return raw(w, tenant, data, epoch, proto)


def raw(w, tenant, data, epoch=1, proto="prometheus.WriteRequest"):
    return request(w, "/api/v1/write", tenant, snappy_literal(data), epoch,
                   **{"Content-Type": "application/x-protobuf;proto="+proto, "Content-Encoding":"snappy"})


def control(q, tenant_id, op, epoch, status=200, **body):
    code, _, data = request(q, "/api/v1/admin/tenant/"+op, tenant_id,
                            json.dumps(dict(reason="integration test", **body)).encode(), epoch)
    assert code == status, (op, code, data[:300])
    if status == 200:
        return json.loads(data)["data"]


def invalid(w, q, rpc):
    for uri in ["/api/v1/query?query=1", "/api/v1/labels", "/api/v1/series", "/api/v1/metadata",
                "/api/v1/status/buildinfo", "/api/v1/rules", "/metrics", "/api/v1/status/tenant"]:
        assert http(q+uri, auth=False)[0] == 401, uri
    for uri in ["/api/v1/write","/v1/metrics"]:
        assert http(w+uri, b"invalid", auth=False)[0] == 401
    assert http(q+"/-/ready", auth=False)[0] == 200
    url = q+"/api/v1/query?query=1"
    h = tenancy.headers()
    for tag in ("0","01","-7","+1","1|2","1,2","1 2","18446744073709551616","",None):
        tmp = h.copy()
        tmp.pop("X-Scope-OrgID")
        if tag is not None:
            tmp["X-Scope-OrgID"]=tag
        assert http(url, headers=tmp, auth=False)[0] == 400, tag
    for changes in [dict(iss="unknown"),dict(aud="another"),dict(exp=1),dict(nbf=int(time.time())+999)]:
        assert http(url, headers=tenancy.headers(**changes), auth=False)[0]==401
    for hdr in [{**h, "X-Scope-OrgID":"202"},tenancy.headers("303"),tenancy.headers(epoch=2),
                tenancy.headers(scope="platform"),tenancy.headers(scope="write")]:
        assert http(url, headers=hdr, auth=False)[0] == 403, hdr["X-Scope-OrgID"]
    conn=HTTPConnection(urlparse(q).netloc, timeout=10)
    conn.putrequest("GET","/api/v1/query?query=1")
    for k,v in h.items():
        conn.putheader(k,v)
    conn.putheader("x-scope-orgid","101")
    conn.endheaders()
    assert conn.getresponse().status==400
    conn.close()
    with otlp.grpc.insecure_channel(rpc) as ch:
        stub=otlp.MetricsServiceStub(ch)
        for meta,code in [((),otlp.grpc.StatusCode.UNAUTHENTICATED),
                          (tenancy.metadata()+(("x-scope-orgid","202"),),otlp.grpc.StatusCode.INVALID_ARGUMENT),
                          (tenancy.metadata(scope="read"),otlp.grpc.StatusCode.PERMISSION_DENIED)]:
            try:
                stub.Export(otlp.delta(time.time_ns(),9),metadata=meta,timeout=5)
            except otlp.grpc.RpcError as e:
                assert e.code()==code, (code,e.code())
            else:
                raise AssertionError("unbound export accepted")


def ingest(w,q,rpc,t):
    invalid(w, q, rpc)
    for id_,v in [("101",11),("202",41)]:
        assert write(w,id_,[(t,v)])[0]==204
        result=write(w,id_,[(t+1000,v+1)],v2=True)
        assert result[0]==204 and result[1]["X-Prometheus-Remote-Write-Samples-Written"]=="1", result
        assert write(w,id_,[(t+1000,v+2)])[0]==400
        assert write(w,id_,[(t,v)])[0]==204
        unique=series({"__name__":"only_"+id_,"private":id_},[(t,v)])
        assert raw(w,id_,unique)[0]==204
        for i in range(2):
            msg=otlp.delta(t*10**6-(1-i)*60*10**9,v+i,"m_count_total")
            msg.resource_metrics[0].scope_metrics[0].metrics[0].description="help-"+id_
            if i==0:
                result=request(w,"/v1/metrics",id_,msg.SerializeToString(),**{"Content-Type":"application/x-protobuf"})
                assert result[0]==200,result
            else:
                with otlp.grpc.insecure_channel(rpc) as ch:
                    assert not otlp.MetricsServiceStub(ch).Export(msg,metadata=tenancy.metadata(id_),timeout=8).partial_success.rejected_data_points
    check(q,t)
    print("strict ingress, v1/v2, OTLP HTTP+gRPC, Delta, metadata, labels and equal IDs passed")


def check(q,t,epoch=1):
    for id_,v,other in [("101",11,"202"),("202",41,"101")]:
        e = 1 if id_=="101" else epoch
        assert values(q,id_,"same",e)[0]["value"][1]==str(v+1)
        assert values(q,id_,"m_count_total",e)[0]["value"][1]==str(v+v+1)
        assert values(q,id_,"absent(only_"+other+")",e)[0]["value"][1]=="1"
        assert values(q,id_,'sum({__name__!~"same|m_count_total",private!=""})',e)[0]["value"][1]==str(v)
        assert values(q,id_,'label_replace(same, "tenant_id", "untrusted", "tenant_id", ".*")',e)[0]["value"][1]==str(v+1)
        assert get(q,id_,"metadata",e)["m_count_total"][0]["help"]=="help-"+id_
        assert get(q,id_,"label/private/values",e)==[id_]
        assert get(q,id_,"series",e,**{"match[]":"same"})==[{"__name__":"same","tenant_id":"business"}]
        r=get(q,id_,"query_range",e,query="same",start=t//1000,end=t//1000+1,step="1s")
        assert [x[1] for x in r["result"][0]["values"]]==[str(v),str(v+1)]


def transitions(w,q,t):
    assert control(q,"202","read-only",1)["auth_epoch"]==2
    assert write(w,"202",[(t+2000,99)],2)[0]==403
    check(q,t,2)
    assert request(q,"/api/v1/query?query=same","202")[0]==403
    assert control(q,"202","freeze",2)["auth_epoch"]==3
    assert request(q,"/api/v1/query?query=1","202",epoch=3)[0]==403
    assert write(w,"101",[(t,11)])[0]==204
    assert control(q,"202","activate",3)["auth_epoch"]==4
    check(q,t,4)
    assert len(get(q,"202","status/tenant",4)["audit"])==3
    control(q,"404","create",0,tenant=dict(id="404",name="new",quotas=dict(registered_series=1)))
    assert write(w,"404",[(t,8)])[0]==204
    assert raw(w,"404",series({"__name__":"other"},[(t,0)]))[0]==429
    assert write(w,"404",[(t+1000,9)])[0]==204
    print("read-only, freeze, epoch revocation, activation, create and series quota passed")


def grants(q):
    path="/api/v1/query?query=same"
    def delegated(epoch, sub="debug-reader"):
        return request(q, path, "404", epoch=epoch, scope="temporary_read", Authorization="Bearer "+tenancy.bearer(
            "404", epoch, "temporary_read", sub=sub))[0]
    assert delegated(1)==403
    expiry=int(time.time()*1000)+1500
    control(q,"404","grant-read",1,subject="debug-reader",expires_at_ms=expiry)
    assert delegated(2)==200 and delegated(2,"bystander")==403
    assert request(q,path,"404",epoch=2,scope="grant")[0]==403
    eventually(lambda: delegated(2)==403,5)
    control(q,"404","grant-read",2,subject="debug-reader",expires_at_ms=expiry+60000)
    assert delegated(3)==200
    control(q,"404","revoke-read",3,subject="debug-reader")
    assert delegated(3)==403 and delegated(4)==403
    audit=get(q,"404","status/tenant",4)["audit"]
    assert audit[0]["grantee"]=="debug-reader" and audit[0]["operation"]=="revoke-read"
    print("temporary read grants require matching subject and expire or revoke across warmed reads")


def quotas(writers,q,t):
    control(q,"505","create",0,tenant=dict(id="505",name="quota",quotas=dict(samples_per_second=2)))
    while time.time()%1 > .30:
        time.sleep(.01)
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        results=list(pool.map(lambda item: write(item[1],"505",[(t+item[0]*2000,7),(t+item[0]*2000+1000,8)])[0],enumerate(writers)))
    assert sorted(results)==[204,429],results
    assert len(values(q,"505","same[1m]")[0]["values"])==2
    report=get(q,"505","status/usage")
    ledger=report["ledger"]
    assert ledger["chargedSamplesTotal"]==2 and ledger["rejected"]=={"samples_per_second":1},ledger
    assert sum(s["registeredSeries"] for s in report["shards"])==1,report
    assert request(q,"/api/v1/status/usage","505",scope="read")[0]==403
    print("simultaneous write quotas and per-tenant accounting passed")
    data=series({"__name__":"wire_bytes"},[(t,1)])
    control(q,"511","create",0,tenant=dict(id="511",name="wire",quotas=dict(
        decoded_bytes_per_second=len(data))))
    assert raw(writers[0],"511",data)[0]==204
    large=series({"__name__":"wire_bytes","extra":"x"*500},[(t,2)])
    code,headers,_=raw(writers[-1],"511",large)
    assert code==429 and headers.get("Retry-After"), (code,headers)
    ledger=get(q,"511","status/usage")["ledger"]
    assert ledger["chargedDecodedBytesTotal"]==len(data),ledger
    assert ledger["rejected"]=={"decoded_bytes_per_second":1},ledger
    control(q,"606","create",0,tenant=dict(id="606",name="series",quotas=dict(
        new_series_per_second=1, queued_bytes=65536, query_max_samples=1, concurrent_queries=1)))
    while time.time()%1>.25:
        time.sleep(.01)
    assert write(writers[0],"606",[(t,4)])[0]==204
    assert raw(writers[-1],"606",series({"__name__":"second"},[(t,8)]))[0]==429
    assert write(writers[-1],"606",[(t+1000,5)])[0]==204
    res = request(q,"/api/v1/query?query=same%5B1m%5D","606")
    assert res[0]==429, res
    assert values(q,"606","same",time=t/1000)[0]["value"][1]=="4"
    control(q,"707","create",0,tenant=dict(id="707",name="space",quotas=dict(local_bytes=1)))
    assert write(writers[0],"707",[(t,4)])[0]==429
    print("new series, concurrent read, logical sample and local disk budgets passed")


@contextlib.contextmanager
def single(binary,root,**options):
    w, rpc = loopback_addrs(2)
    command=[binary,"--config",tenancy.local(root,**options),"--data-dir",str(root/"node"),"--http-addr",w,"--grpc-addr",rpc]
    with process(command,root/"server.log") as proc:
        wait_ready(proc,"http://"+w)
        yield proc,"http://"+w,rpc


def run(binary):
    tenants=[dict(id=id_,name="tenant-"+id_) for id_ in ["101","202"]]
    t=(int(time.time())-10)*1000
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        with single(binary,root,tenants=tenants) as (p,q,rpc):
            ingest(q,q,rpc,t)
            transitions(q,q,t)
            grants(q)
            quotas([q,q],q,t)
            p.kill()
            p.wait()
        with single(binary,root,tenants=tenants) as (_,q,_):
            check(q,t,4)
            assert values(q,"404","same",4)[0]["value"][1]=="9"
            assert len(get(q,"202","status/tenant",4)["audit"])==3
            assert get(q,"505","status/usage")["ledger"]["chargedSamplesTotal"]==2
        print("standalone SIGKILL and directory recovery passed")
    with tempfile.TemporaryDirectory() as tmp,Cluster(binary,tmp,shards=1,slots=1) as c:
        c.cfg["tenants"]=tenants
        c.config()
        c.launch()
        w,q=c.urls[c.inserts[0]],c.urls[c.selects[0]]
        ingest(w,q,c.grpc[c.inserts[0]],t)
        c.stop(c.stores[0],kill=True)
        check(c.urls[c.selects[1]],t)
        c.start(c.stores[0])
        c.wait()
        c.admin("repair")
        # All changes are published by the offline signer. The authenticated
        # cluster API exposes the current generation and has no mutation path.
        assert request(q,"/api/v1/admin/tenant/freeze","202",b'{}')[0] in (404,405)
        tenant=tenants[1]
        for epoch, state in enumerate(("read_only","frozen","active"), start=2):
            tenant.update(state=state,auth_epoch=epoch)
            if epoch==4:
                tenants.append(dict(id="404",name="new",quotas=dict(registered_series=1)))
            c.publish(c.candidate("generation-"+str(epoch)))
            c.wait()
            assert request(q,"/api/v1/query?query=same","202",epoch=epoch-1)[0]==403
            assert write(w,"101",[(t,11)])[0]==204
            if state!="active":
                assert write(w,"202",[(t+2000,99)],epoch)[0]==403
            if state=="frozen":
                assert request(q,"/api/v1/query?query=1","202",epoch=epoch)[0]==403
            else:
                check(q,t,epoch)
        assert write(w,"404",[(t,8)])[0]==204
        assert raw(w,"404",series({"__name__":"other"},[(t,0)]))[0]==429
        assert write(w,"404",[(t+1000,9)])[0]==204
        c.admin("checkpoint")
        for n in c.stores:
            c.stop(n,kill=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        check(q,t,4)
        assert values(q,"404","same")[0]["value"][1]=="9"
        assert get(q,"202","status/tenant",4)["generation"]==4
        print("RF3 replica restart, repair, barriers, checkpoints and restart passed")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    run(parser.parse_args().binary)
