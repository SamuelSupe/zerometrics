"""Signed joins, weighted moves, isolation and provable live cutover."""
import argparse
import json
from pathlib import Path
import tempfile
import time

from cluster import Cluster, eventually, http
from generations import push, read, verify


def join_leave(binary, root):
    with Cluster(binary, root, shards=8, slots=8, extra=1, mode="all") as c:
        fourth = c.nodes.pop()
        node = c.cfg["storage"].pop()
        c.config()
        c.launch()
        before = verify(c,1)["route"]["ring"]
        t, count = int(time.time()-60)*1000, 43
        push(c,t,count,1)
        c.nodes.append(fourth)
        node.update(weight=240, zone="d")
        c.cfg["storage"].append(node)
        prepare = c.candidate("provision")
        # There is no existing generation for a new identity to isolate.
        assert c.publish(prepare, check=False, timeout=10).returncode
        old, c.path = c.path, prepare
        c.start(fourth,"--join","--previous-config",old,"--config-public-key",c.public)
        c.path = old
        eventually(lambda: http(c.urls[fourth]+"/-/healthy")[0]==200)
        assert http(c.urls[fourth]+"/-/ready")[0] == 503
        c.publish(prepare)
        verify(c,2)
        node["standby"] = False
        c.cfg["previous"] = {name:100 for name in c.stores}
        c.publish(c.candidate("expand"))
        route = verify(c,3)["route"]
        target = route["pending"]["next"]
        addition, = set(target["active"]) - set(before["active"])
        moves = 0
        for a,b in zip(before["ranges"],target["ranges"],strict=True):
            old,new = set(a["owners"]),set(b["owners"])
            assert len(old)==len(new)==3
            if old != new:
                assert new-old == {addition} and len(old-new)==1
                moves += 1
            assert set(b["spares"][0]["replaces"]) == new
        assert moves
        push(c,t+1000,count,2)
        del c.cfg["previous"]
        c.publish(c.candidate("promote"))
        verify(c,4)
        read(c,t+1000,count,2)
        c.cfg["previous"]={n["id"]:n.get("weight",100) for n in c.cfg["storage"]}
        node["standby"]=True
        c.publish(c.candidate("drain"))
        del c.cfg["previous"]
        c.publish(c.candidate("finish"))
        assert verify(c,6)["route"]["ring"]["ranges"] == before["ranges"]
        c.cfg["storage"].pop()
        remove = c.candidate("remove")
        eventually(lambda: not c.status(fourth)["slots"])
        assert json.loads(c.publish(remove).stdout)["rolling"]
        assert c.processes[fourth].wait(timeout=10)==0
        assert not list((root/fourth/"snapshots").iterdir())
        c.stop(fourth)
        c.nodes.remove(fourth)
        verify(c,7)
        read(c,t+1000,count,2)
        print("uncommissioned join, weighted rendezvous movement, drain, reclamation and retirement passed")


def isolated_cut(binary, root, mode):
    with Cluster(binary,root,shards=8,slots=8,extra=2,mode=mode) as c:
        for i,node in enumerate(c.cfg["storage"]):
            node.update(standby=i>=4, zone=f"z{i}")
        c.config()
        c.launch()
        t, count = int(time.time()-30)*1000, 73
        push(c,t,count,1)
        old = root/"one.yaml"
        old.write_bytes(c.path.read_bytes())
        old.with_suffix(".pub").write_bytes(c.public.read_bytes())
        for n in c.nodes[:-1]:
            if c.status(n)["slots"]:
                down = n
                break
        c.stop(down,kill=True)
        c.cfg["previous"]={n:100 for n in c.nodes[:-1]}
        c.cfg["storage"][-1]["standby"]=False
        assert json.loads(c.publish(c.candidate("expand")).stdout)["isolated"]==[down]
        two = root/"two.yaml"
        two.write_bytes(c.path.read_bytes())
        two.with_suffix(".pub").write_bytes(c.public.read_bytes())
        push(c,t+1000,count,2)
        del c.cfg["previous"]
        promote = c.candidate("promote")
        if mode=="fast":
            denied=c.publish(promote,check=False)
            assert denied.returncode and "safe historical" in denied.stderr,denied
            assert not promote.with_suffix(".active").exists()
            assert c.status(c.inserts[0])["generation"]==2
            push(c,t+2000,count,3)
            c.start(down)
            eventually(lambda: c.admin("preflight",check=False).returncode==0)
            c.publish(promote)
            read(c,t+2000,count,3)
            print("W1 blocked unsafe cutover without read coverage, dual writes stayed active and safe retry passed")
        else:
            result = json.loads(c.publish(promote).stdout)
            assert result["coverage_digest"] and result["isolated"]==[down]
            push(c,t+2000,count,3)
            read(c,t+2000,count,3)
            current, c.path = c.path, old
            c.start(down)
            eventually(lambda: http(c.urls[down]+"/-/healthy")[0]==200)
            c.admin("catch-up","--to",down,"--next-config",two)
            c.path = two
            c.admin("catch-up","--to",down,"--next-config",current)
            c.path = current
            c.wait()
            verify(c,3)
            c.admin("repair")
            c.admin("repair","--verify-only")
            read(c,t+2000,count,3)
            print(mode,"historical and target coverage with isolated owner, two-generation rejoin and exact results passed")


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--binary",required=True)
    p.add_argument("--only",choices=["membership","fast","all","quorum"])
    args=p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        if args.only in (None,"membership"):
            join_leave(args.binary,Path(tmp)/"join")
        for mode in ("all","quorum","fast"):
            if args.only in (None,mode):
                isolated_cut(args.binary,Path(tmp)/mode,mode)
