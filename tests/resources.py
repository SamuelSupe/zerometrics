"""Check local accounting, disjoint gateway shares and cold read charges."""
import argparse
from pathlib import Path
import tempfile
import time

from multi import Cluster, eventually, get, values, write
from objects import ready, settings, telemetry


def exercise(c, cfg):
    c.cfg.update(cfg)
    c.config()
    c.launch()
    writers = [c.urls[n] for n in c.inserts]
    readers = [c.urls[n] for n in c.selects]
    end = int(time.time())*1000
    telemetry(writers[0], end, "202", 1)
    eventually(lambda: ready(readers[0], "202"), 30)
    limits = dict(samples_per_second=3, decoded_bytes_per_second=65536, queued_bytes=1 << 20,
                  concurrent_queries=2, query_queue_timeout_ms=500, cold_read_concurrency=1,
                  cold_read_mib_per_second=5, cold_read_requests=256, cache_bytes=32,
                  archive_mib_per_second=1, archive_concurrency=1)
    cfg["tenants"][1].update(quotas=limits, auth_epoch=2, quota_version=2)
    c.publish(c.candidate("resources"))
    c.wait()
    t = int(time.time()-1)*1000
    denied = write(writers[1], "202", [(t,9),(t+1,12)], 2)
    assert denied[0]==429 and denied[1].get("Retry-After"), denied
    assert write(writers[0],"202",[(t,9),(t+1,12)],2)[0]==204
    assert write(writers[1],"202",[(t+2,15)],2)[0]==204
    assert write(writers[1],"101",[(t,8),(t+1,9),(t+2,10)])[0]==204
    for reader in readers:
        rows = values(reader,"202","sum(temp:zm:short:count)",2,time=end/1000)
        assert rows[0]["value"][1] == "64", rows
        assert values(reader,"202","sum_over_time(same[1m])",2)[0]["value"][1]=="36"
        assert values(reader,"101","sum_over_time(same[1m])")[0]["value"][1]=="27"
    entries=[]
    for n in c.inserts+c.selects:
        state=get(c.urls[n],"202","status/usage",2,local="true")
        assert state["ledgerScope"]=="gateway" and state["gateway"]==n
        assert state["generation"]==2
        entry=state["ledger"]
        assert entry["reservedBytes"]==entry["queuedQueries"]==entry["concurrentQueries"]==0, entry
        entries.append(entry)
    assert [v["chargedSamplesTotal"] for v in entries] == [2,1,0,0], entries
    assert entries[1]["rejected"]["samples_per_second"]==1
    assert sum(v["chargedColdBytesTotal"] for v in entries[2:])>0,entries
    assert get(writers[1],"101","status/usage")["ledger"]["rejected"]=={}
    state=get(readers[0],"202","status/usage",2)
    assert sum(s["registeredSeries"] for s in state["shards"])>0
    print("static sample shares, independent tenants, gateway scope, cold bytes and reservation cleanup passed")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, Cluster(args.binary,tmp,shards=4) as cluster:
        config=settings(dict(service="fs",root=str(Path(tmp)/"bucket")),raw_keep="2m")
        config["node_resources"].update(cold_read_concurrency=2,archive_upload_concurrency=2)
        exercise(cluster,config)
