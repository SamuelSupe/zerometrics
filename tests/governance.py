"""Cancellation must reach queued, blocking and distributed work, even through another gateway."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import time
from urllib.parse import urlencode
from unittest.mock import patch

from multi import Cluster, eventually, get, request, single, write

CONFIG=dict(tenants=[
    dict(id="101", name="bounded", quotas=dict(concurrent_queries=1, queued_queries=1,
        query_queue_timeout_ms=4500, query_timeout_ms=5500, query_max_samples=2,
        query_max_range_ms=120000, query_max_points=4)),
    dict(id="202", name="independent",quotas=dict(query_max_response_bytes=32))
],node_resources=dict(query_queue_capacity=16, slow_query_ms=10, query_history=12))


def run(w, q, admin, gates, marker, c=None):
    t=int(time.time()-3)*1000
    assert write(w, "101", [(t,1),(t+1000,2)])[0]==204
    def report():
        return get(admin,"101","status/queries")
    def cancel(ident,tenant="101",scope="operate"):
        return request(admin,"/api/v1/admin/queries/"+ident+"/cancel",tenant,b"",scope=scope)
    def find(phase):
        return next((e for e in report()["active"] if e["state"]==phase),None)
    def instant(expr,tenant="101",**options):
        return request(q,"/api/v1/query?"+urlencode(dict(time=t/1000+1,query=expr,**options)),tenant)
    def many(seconds,step):
        return request(q,"/api/v1/query_range","101",urlencode(dict(query="same",start=t/1000,
                       end=t/1000+seconds,step=step)).encode())
    assert request(admin,"/api/v1/status/queries","101",scope="read")[0]==403
    assert not report()["partial"]
    assert instant("same[1m]")[0]==200
    assert instant("same[1m]","202")[0]==429
    assert instant("sum_over_time(same[1m])+max_over_time(same[1m])")[0]==429
    assert many(100,20)[0]==429
    assert many(125,125)[0]==429
    response=many(3,1)
    assert response[0]==200, response
    record=next(r for r in report()["recent"] if r["id"]==response[1]["x-zerometrics-query-id"])
    assert record["selectionBytes"]>0,record
    for p in gates: p.touch()
    with ThreadPoolExecutor(3) as jobs:
        try:
            active=jobs.submit(instant,'same{tenant_id=~"business|unprintable-secret"} # confidential')
            eventually(marker.exists,3)
            live=eventually(lambda:find("running"),3)
            assert "unprintable-secret" not in str(live) and "confidential" not in str(live),live
            assert 'same{' in live["query"] and live["fingerprint"], live
            queued=jobs.submit(instant,"sum(same)")
            waiting=eventually(lambda:find("queued"),2)
            eventually(lambda:get(q,"101","status/usage",local="true")["ledger"]["queuedQueries"]==1,2)
            assert instant("1")[0]==429
            if c:
                # Both one-unit shares go to the first identity. A second
                # selector can still inspect and cancel ongoing queries.
                assert request(admin,"/api/v1/query?query=1","101")[0]==429
            assert cancel(live["id"],scope="read")[0]==403
            assert cancel(live["id"],tenant="202")[0]==404
            assert not active.done()
            assert cancel(waiting["id"])[0]==200
            code,h,body=queued.result(timeout=2)
            assert code==503 and json.loads(body)["errorType"]=="canceled", (code,body)
            assert h["x-zerometrics-query-id"]==waiting["id"]
            eventually(lambda:get(q,"101","status/usage",local="true")["ledger"]["queuedQueries"]==0,2)
            assert instant("same", timeout="50ms")[0]==503
            assert cancel(live["id"])[0]==200
            code,h,body=active.result(timeout=2)
            assert code==503 and json.loads(body)["errorType"]=="canceled", (code,body)
            assert cancel(live["id"])[0]==404
            eventually(lambda:get(q,"101","status/usage",local="true")["ledger"]["concurrentQueries"]==0,3)
            r=report()
            assert not r["active"] and r["slowCount"]>=2 and r["canceledCount"]==2 and r["timeoutCount"]==1, r
            assert r["slowGroups"] and r["rejectedCount"]>=4, r
            assert "unprintable-secret" not in str(r) and "confidential" not in str(r)
            assert not get(admin,"202","status/queries")["canceledCount"]
            if c:
                def released():
                    return all(b"\nzerometrics_read_snapshots 0\n" in request(c.urls[n],"/metrics","101")[2] for n in c.stores)
                eventually(released,3)
        finally:
            for p in gates:p.unlink(missing_ok=True)
    for _ in range(14):
        assert instant("same")[0]==200
    assert len(report()["recent"])==12
    if c:
        c.stop("select-0",kill=True)
        r=report()
        assert r["partial"] and r["missingGateways"]==["select-0"],r
    print("standalone" if c is None else "cross-gateway",
          "active and queued cancellation, timeout, redaction, bounded history, resource caps and cleanup passed")


def test(binary):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d)
        gate=root/"query.gate"
        with patch.dict(os.environ,ZM_TEST_QUERY_GATE=str(gate)),single(binary,root,**CONFIG) as (_,q,_):
            run(q,q,q,[gate],gate.with_suffix(".started"))
        with Cluster(binary, root/"cluster",shards=2,slots=4) as c:
            c.cfg.update(CONFIG)
            c.config()
            c.launch()
            links=c.root/"links"
            links.mkdir(exist_ok=True)
            gates=[links/("select-0--"+n+"-pause-scan") for n in c.stores]
            run(c.urls[c.inserts[0]],c.urls["select-0"],c.urls["select-1"],gates,links/"select-0--store-0-scanning",c)


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    test(ap.parse_args().binary)
