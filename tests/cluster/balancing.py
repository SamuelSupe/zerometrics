"""Weighted rendezvous must preserve minimum movement and safe failure domains."""
import argparse
import json
from pathlib import Path
import tempfile
import time

from cluster import Cluster, write, series
from generations import verify
from shared_nothing import value, isolated


def test(binary, root):
    with Cluster(binary, root, shards=32, slots=32, extra=1, mode="all") as c:
        for i, node in enumerate(c.cfg["storage"]):
            node.update(standby=False, zone=f"z{i}")
        c.config()
        c.launch()
        t = int(time.time()-30)*1000
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        data = b"".join(series({"__name__":"balance","id":str(i)},[(t,i+1)]) for i in range(96))
        assert write(w,data)[0]==204
        reduced = c.nodes[0]
        rid = c.status(reduced)["node"]
        original = verify(c,1)
        assert original["w3_single_failure_slots"] == 32
        before = original["route"]["ring"]["ranges"]
        # A tiny weight keeps the node eligible for a handoff. It does
        # not permit arbitrary rearrangement of the other three owners.
        c.cfg["storage"][0]["weight"]=1
        c.cfg["previous"]={n:100 for n in c.nodes}
        draft=c.candidate("rebalance")
        plan=json.loads(c.admin("plan","--next-config",draft).stdout)
        assert plan["rolling"] and plan["dual_write"] and plan["moved_slots"] > 0
        assert plan["w3_single_failure_slots"] == 32
        c.publish(draft)
        after = verify(c,2)["route"]["pending"]["next"]["ranges"]
        moved = 0
        for a,b in zip(before,after,strict=True):
            old,new = set(a["owners"]),set(b["owners"])
            if old!=new:
                assert old-new == {rid} and len(new-old)==1
                moved += 1
        assert moved
        with isolated(c, c.inserts[0], reduced):
            assert write(w,data)[0]==204
        del c.cfg["previous"]
        c.publish(c.candidate("finish"))
        assert verify(c,3)["route"]["ring"]["ranges"]==after
        assert value(q,"sum(balance)",t)==str(96*97//2)
        c.admin("repair")
        c.admin("repair","--verify-only")
        print("weighted movement, per-ring W3 protection, degraded replay and stable data passed")


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    args=ap.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        test(args.binary,Path(tmp))
