"""Kill the real process on both sides of every archive durability boundary."""
import argparse
import contextlib
import os
from pathlib import Path
import signal
import tempfile
import time

from multi import Cluster, control, eventually, raw, series, single, values, write
from objects import ready, settings, status


def config(root):
    cfg = settings(dict(service="fs", root=str(root/"objects")), ids=["101"],
                   backfill="2s", raw_keep="4s", age="2500ms")
    cfg["node_resources"]["gc_grace"] = "250ms"
    return cfg


@contextlib.contextmanager
def serve(binary, root, cfg, kill=None):
    if kill:
        os.environ["ZM_TEST_KILL_AT"] = "archive_"+kill
    try:
        with single(binary, root, checkpoint_interval="80ms", **cfg) as (proc, url, _):
            yield proc, url
    finally:
        os.environ.pop("ZM_TEST_KILL_AT", None)


def samples(w):
    end = (int(time.time())+1)*1000
    data = b"".join(series({"__name__":"temp","instance":str(i),"zone":"west"},
                           [(end-500, i+1), (end-100, i+2)]) for i in range(12))
    result = raw(w, "101", data)
    assert result[0] == 204, result
    return end


def check(q, end, epoch=1):
    for stat, value in (("sum", "168"), ("count", "24"), ("first","1"), ("last","2")):
        result = values(q, "101", "temp:zm:short:"+stat, epoch, time=end/1000)
        assert len(result) == 1 and result[0]["value"][1] == value, (stat, result)


def repair(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg = config(root)
        cfg["tenants"][0]["policy"]["tiers"][0]["storage"]["evict_after"] = "6s"
        with serve(binary, root, cfg) as (_, q):
            end = samples(q)
            first = eventually(lambda: status(q)["objects"], 8)[0]
            old, = (root/"objects").rglob("*.zmo")
            old.write_bytes(old.read_bytes()[:-11])
            check(q, end)
            def repaired():
                state = status(q)
                return (state["repaired"] and not state["repairRequired"] and
                        state["objects"][0]["digest"] != first["digest"] and ready(q))
            eventually(repaired, 15)
            check(q, end)
            eventually(lambda: not old.exists())
            assert len(list((root/"objects").rglob("*.zmo"))) == 1
        print("verified local source repaired a corrupt object before final eviction")


def quota(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cfg = config(root)
        spec = cfg["tenants"][0]
        spec["quotas"] = dict(remote_bytes=1)
        with serve(binary, root, cfg) as (_, q):
            end = samples(q)
            eventually(lambda: status(q)["lastError"] == "quota", 10)
            assert not list((root/"objects").rglob("*.zmo"))
            check(q, end)
            control(q, "101", "update", 1, tenant=dict(spec, quotas=dict(remote_bytes=1<<20)))
            eventually(lambda: ready(q, "101", 2), 10)
            check(q, end, 2)
        print("archive quota preserved local data and resumed after a live quota revision")


def interrupted(binary, stage):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        cfg=config(root)
        changing=stage.endswith(("rewrite","delete"))
        if changing:
            with serve(binary,root,cfg) as (_,q):
                end=samples(q)
                eventually(lambda:ready(q),10)
            store = dict(service="fs", root=str(root/"new"), version=2, previous=[cfg["object_stores"]["cold"]])
            cfg["object_stores"]["cold"]=store
        with serve(binary,root,cfg,stage) as (p,q):
            if changing:
                with contextlib.suppress(OSError):
                    control(q,"101","update",1,tenant=cfg["tenants"][0])
                    # Opening the new generation starts its maintenance actor.
                    status(q,"101",2)
            else:
                end=samples(q)
            assert p.wait(16)==-signal.SIGKILL,stage
        epoch=2 if changing else 1
        with serve(binary,root,cfg) as (_,q):
            check(q,end,epoch)
            def settled():
                state=status(q,"101",epoch)
                return (ready(q,"101",epoch) and state["retired"]==0 and not state["pendingUpload"]
                        and all(o["bindingVersion"]==epoch for o in state["objects"]))
            eventually(settled,15)
            check(q,end,epoch)
            eventually(lambda: not values(q,"101","temp[1s]",epoch,time=end/1000))
            assert len(list(root.rglob("*.zmo")))==1
            assert len(list(root.rglob("*.zmi")))==1
        print("SIGKILL",stage,"preserved exactly one valid archive")


def outage(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        cfg=config(root)
        (root/"objects").write_text("unavailable")
        with serve(binary,root,cfg) as (_,q):
            end=samples(q)
            eventually(lambda: status(q)["failures"]>0)
            eventually(lambda:time.time()*1000>end+4200)
            check(q,end)
            state=status(q)
            assert not state["objects"] and state["tiers"][0]["localBytes"]>0, state
            (root/"objects").unlink()
            eventually(lambda:ready(q),15)
            check(q,end)
        print("provider outage kept the only source and recovered automatically")


def failover(binary):
    with tempfile.TemporaryDirectory() as tmp, Cluster(binary,tmp,shards=1) as c:
        c.cfg.update(config(Path(tmp)))
        c.config()
        owner=c.start("store-0","--bootstrap",env={"ZM_TEST_KILL_AT":"archive_after_upload"})
        for n in c.stores[1:]:
            c.start(n,"--bootstrap")
        for n in c.inserts+c.selects:
            c.start(n)
        c.wait()
        end=samples(c.urls[c.inserts[0]])
        assert owner.wait(18)==-signal.SIGKILL
        c.stop("store-0")
        q=c.urls[c.selects[0]]
        eventually(lambda:ready(q),25)
        check(q,end)
        c.start("store-0")
        c.wait()
        check(q,end)
        print("RF3 query survived upload interruption and independent local recovery")


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    ap.add_argument("--stage")
    args=ap.parse_args()
    for name in ["upload","verify","manifest","eviction","rewrite","delete"]:
        for side in ["before","after"]:
            stage=side+"_"+name
            if args.stage in (None,stage):
                interrupted(args.binary,stage)
    if args.stage in (None,"outage"):
        outage(args.binary)
    if args.stage in (None,"failover"):
        failover(args.binary)
    if args.stage in (None,"repair"):
        repair(args.binary)
    if args.stage in (None,"quota"):
        quota(args.binary)
