"""Static gateway shares and independent slot capacity survive routing changes."""
import argparse
from pathlib import Path
import tempfile
import time

from cluster import Cluster
from multi import get, raw, series, values, write


def check(binary, root):
    with Cluster(binary, root, shards=1, slots=1, mode="all") as c:
        c.cfg["tenants"] = [
            dict(id="101", name="strict", quotas=dict(samples_per_second=3)),
            dict(id="202", name="capacity", quotas=dict(registered_series=2))]
        c.config()
        c.launch()
        w0, w1 = [c.urls[n] for n in c.inserts]
        q = c.urls[c.selects[0]]
        t = int(time.time()-10)*1000

        def ledger(i):
            data=get(c.urls[c.inserts[i]],"101","status/usage")
            assert data["ledgerScope"]=="gateway" and data["gateway"]==c.inserts[i]
            return data["ledger"]

        # An uneven split allocates the remainder to the first stable id.
        assert write(w1,"101",[(t,1),(t+1,2)])[0] == 429
        assert write(w0,"101",[(t,1),(t+1,2)])[0] == 204
        assert write(w1,"101",[(t+2,3)])[0] == 204
        assert [ledger(i)["chargedSamplesTotal"] for i in range(2)] == [2,1]
        c.publish(c.candidate("renew"))
        assert [ledger(i)["chargedSamplesTotal"] for i in range(2)] == [2,1]
        c.stop(c.inserts[0],kill=True)
        assert write(w1,"101",[(t+5,5),(t+6,6)])[0]==429
        c.start(c.inserts[0])
        c.wait()
        assert ledger(0)["chargedSamplesTotal"]==0 and ledger(1)["chargedSamplesTotal"]==1
        assert values(q,"101","sum_over_time(same[1m])")[0]["value"][1]=="6"

        def add(gateway, tag, time):
            return raw(gateway,"202",series({"__name__":"limited","item":tag},[(time,1)]))[0]

        assert add(w0,"first",t)==204 and add(w1,"second",t)==204
        assert add(w1,"third",t)==429
        c.admin("checkpoint")
        for n in c.nodes:
            c.stop(n,kill=True)
            c.start(n)
        c.wait()
        assert add(w0,"third",t+1)==429
        assert add(w1,"first",t+1)==204
        assert values(q,"202","count(limited)")[0]["value"][1]=="2"
        print("static remainders, no lending on outage, hot lease renewal, independent usage and persistent slot capacity passed")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as root:
        check(args.binary,Path(root))
