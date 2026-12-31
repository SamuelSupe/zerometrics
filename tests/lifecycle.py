"""Irreversible cleanup follows the durable barrier and preserves adjacent data."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import tempfile
import time

from multi import Cluster, control, eventually, get, request, single, values, write
from objects import minio, ready, settings, telemetry, verify


def status(q, tenant="101", epoch=5):
    return get(q, tenant, "status/deletion", epoch)


def prepare(w, q):
    end = int(time.time())*1000
    for i, t in enumerate(["101","202"], 1):
        telemetry(w, end, t, i)
    eventually(lambda: ready(q), 20)
    expected = verify(q, end, "202", 2)
    control(q, "101", "delete", 1)
    assert status(q, epoch=2)["logicalInaccessible"]
    assert request(q, "/api/v1/query?query=1", "101", epoch=2)[0] == 403
    assert write(w, "101", [(end, 1)], 2)[0] == 403
    control(q, "101", "purge", 2, 400)
    control(q, "101", "cancel-delete", 2)
    control(q, "101", "activate", 3)
    verify(q, end, "101", 1, 4)
    control(q, "101", "delete", 4)
    assert request(q, "/api/v1/admin/tenant/purge", "101", b'{"reason":"test"}', 5, "platform")[0] == 403
    assert "cancellation_window" in status(q)["blockers"]
    eventually(lambda: "awaiting_purge" in status(q)["blockers"])
    assert expected == verify(q, end, "202", 2)
    print("logical denial, scoped deletion, cancellation and grace period passed")
    return end, expected


def approve(q):
    reply = control(q, "101", "purge", 5)
    assert reply["purge_started_at"] and reply["auth_epoch"] == 6
    control(q, "101", "cancel-delete", 6, 400)


def signed_deletion(c, w, q):
    end = int(time.time())*1000
    for i, t in enumerate(["101","202"], 1):
        telemetry(w, end, t, i)
    eventually(lambda: ready(q), 35)
    expected = verify(q, end, "202", 2)
    tenant = c.cfg["tenants"][0]
    tenant.update(auth_epoch=2, delete_after=(int(time.time())+60)*1000)
    c.publish(c.candidate("delete"))
    assert "cancellation_window" in status(q, epoch=2)["blockers"]
    assert request(q, "/api/v1/query?query=1", "101", epoch=2)[0] == 403
    assert write(w, "101", [(end, 1)], 2)[0] == 403
    tenant.update(auth_epoch=3, purge=True)
    assert c.sign(c.root/"early.yaml", c.path, check=False).returncode
    del tenant["purge"], tenant["delete_after"]
    tenant["state"] = "frozen"
    c.publish(c.candidate("cancel"))
    tenant.update(state="active", auth_epoch=4)
    c.publish(c.candidate("reactivate"))
    verify(q, end, "101", 1, 4)
    tenant.update(auth_epoch=5, delete_after=(int(time.time())+3)*1000)
    c.publish(c.candidate("final-delete"))
    eventually(lambda: "awaiting_purge" in status(q)["blockers"])
    assert expected == verify(q, end, "202", 2)
    return end, expected


def signed_clearance(c, w, q, end, expected):
    def report():
        data = status(q, epoch=6)
        assert data["logicalInaccessible"]
        return data["physicalComplete"]
    try:
        eventually(report, 40)
    except AssertionError:
        print(status(q, epoch=6))
        raise
    assert request(q, "/api/v1/query?query=1", "101", epoch=6)[0] == 403
    assert write(w, "101", [(end, 7)], 6)[0] == 403
    assert expected == verify(q, end, "202", 2)
    assert not list((c.root/"bucket").glob("**/tenants/101/**/*.zmo"))
    assert not list((c.root/"bucket").glob("**/tenants/101/**/*.zmi"))
    assert all(not list((c.root/n/"working").glob("**/tenants/101")) for n in c.nodes)


def cleared(w, q, root, end, expected):
    def done():
        data = get(q, "101", "status/tenant", 6)
        return data["record"]["tenant"]["state"] == "purged" and data
    try:
        state = eventually(done, 25)
    except AssertionError:
        print(status(q, epoch=6))
        raise
    assert state["record"]["tenant"]["name"] == ""
    assert state["audit"][0]["result"] == "serving_data_removed"
    assert request(q, "/api/v1/query?query=1", "101", epoch=6)[0] == 403
    assert write(w, "101", [(end, 7)], 6)[0] == 403
    control(q, "101", "create", 0, 403, tenant=dict(id="101", name="reused"))
    assert expected == verify(q, end, "202", 2)
    assert not list((root / "bucket").glob("**/tenants/101/**/*.zmo"))
    assert not list((root / "bucket").glob("**/tenants/101/**/*.zmi"))
    print("tombstone, namespace retirement, remote reclamation and adjacent tenant recovery passed")


def cluster(args, root, cfg):
    with Cluster(args.binary, root, shards=4) as c:
        c.cfg.update(cfg)
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        data = signed_deletion(c, w, q)
        c.admin("checkpoint")
        if args.damage:
            victim=c.stores[-1]
            c.stop(victim,kill=True)
            for path in (root/victim/"snapshots").iterdir():
                if path.is_file():
                    with path.open("r+b") as fp:
                        fp.seek(-1,2)
                        v=fp.read(1)[0]
                        fp.seek(-1,2)
                        fp.write(bytes([v^1]))
            c.start(victim)
            eventually(lambda:any(h["damaged"] for m in json.loads(c.admin("status").stdout)["members"].values()
                                  for h in m["slots"].values()))
        tenant = c.cfg["tenants"][0]
        tenant.update(auth_epoch=6, purge=True)
        if not args.damage:
            # An isolated volume must not block logical revocation or
            # falsely report physical clearance before it rejoins.
            victim = c.stores[-1]
            c.stop(victim, kill=True)
        result = json.loads(c.publish(c.candidate("purge")).stdout)
        if not args.damage:
            assert result["isolated"] == [victim], result
            blocked = status(q, epoch=6)
            assert not blocked["physicalComplete"] and "unconfirmed_replica" in blocked["blockers"], blocked
            c.start(victim)
            c.ready(victim)
        tenant.update(auth_epoch=7, purge=False)
        assert c.sign(c.root/"undo.yaml", c.path, check=False).returncode
        tenant.update(auth_epoch=6, purge=True)
        if args.damage:
            repair=json.loads(c.admin("repair").stdout)
            assert repair["damaged"]>0 and repair["repaired"]>=repair["damaged"],repair
            c.ready(victim)
            print("damaged volume rebuilt during irreversible deletion without reviving the tenant")
        signed_clearance(c, w, q, *data)
        for n in c.stores:
            c.stop(n, kill=True)
        for n in c.stores:
            c.start(n)
        for n in c.stores:
            c.ready(n)
        eventually(lambda: get(q, "202", "status/cluster")["complete"])
        signed_clearance(c, w, q, *data)
        print("tenant tombstone and adjacent tenant survived local recovery")
        if args.wait_snapshots:
            eventually(lambda: status(q, epoch=6)["physicalComplete"], 25)
            print("physical clearance confirmed on every storage node")


def local(args, root, cfg):
    cfg["checkpoint_interval"] = "100ms"
    if args.kill:
        os.environ["ZM_TEST_KILL_AT"] = args.kill
    try:
        with single(args.binary, root, **cfg) as (p, q, _):
            data = prepare(q, q)
            approve(q)
            if args.kill:
                assert p.wait(12) != 0
            else:
                cleared(q, q, root, *data)
                p.kill()
                p.wait()
    finally:
        os.environ.pop("ZM_TEST_KILL_AT", None)
    with single(args.binary, root, **cfg) as (_, q, _):
        cleared(q, q, root, *data)
        eventually(lambda: status(q, epoch=6)["physicalComplete"])
        assert not (root/"node/shards/0000/tenants/101").exists()
        print("local data and cache cleared after restart", args.kill or "")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--cluster", action="store_true")
    parser.add_argument("--damage", action="store_true")
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--wait-snapshots", action="store_true")
    parser.add_argument("--kill")
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    with contextlib.ExitStack() as stack:
        root = args.work_dir or Path(stack.enter_context(tempfile.TemporaryDirectory()))
        root.mkdir(exist_ok=True, parents=True)
        store = stack.enter_context(minio(root)) if args.minio else dict(service="fs", root=str(root/"bucket"))
        cfg = settings(store, keep="15m")
        (cluster if args.cluster else local)(args, root, cfg)
