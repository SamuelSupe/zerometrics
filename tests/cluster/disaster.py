"""Coordinated cuts, failed exports and offline recovery into a new ring."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import tempfile
import time

from cluster import Cluster, eventually, series, http
from shared_nothing import pause
from multi import get, values, raw, request, write
from tenant_backup import delta


def run(binary, root):
    t = int(time.time() - 125) * 1000
    backup = root / "independent"
    with Cluster(binary, root/"source", shards=2, slots=8) as c, ThreadPoolExecutor() as pool:
        c.cfg["tenants"].extend([dict(id="202",name="restricted",quotas={"registered_series":8}),
                                  dict(id="303",name="frozen")])
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert write(w, "303", [(t, 4)])[0] == 204
        c.cfg["tenants"][2].update(state="frozen",auth_epoch=2)
        c.publish(c.candidate("freeze"))
        tenants=c.cfg["tenants"]
        assert write(w, "101", [(t, 10)])[0] == 204
        assert write(w, "202", [(t, 13)])[0] == 204
        delta(w, "101", 1, t, 7)
        # A transfer timing out after capture must not publish anything, or
        # leave subsequent catalog changes or writes fenced.
        partial = root/"expired"
        gate, marker = pause(c, "store-1", "BACKUP_ENCODE")
        try:
            job = pool.submit(c.admin, "backup", "--archive", partial,
                              "--admin-timeout", "2s", check=False)
            eventually(marker.exists, 3)
            assert job.result(timeout=8).returncode
            assert not partial.exists()
        finally:
            gate.unlink()
        assert write(w, "101", [(t+1, 11)])[0] == 204
        c.admin("preflight")
        gate, marker = pause(c, "store-2", "BACKUP_ENCODE")
        try:
            job = pool.submit(c.admin, "backup", "--archive", backup)
            eventually(marker.exists, 5)
            # A storage starts encoding as soon as its own cut is taken.
            # The writer barrier opens only after all cuts and metadata.
            eventually(lambda: all(http(c.urls[n]+"/-/ready")[0] == 200 for n in c.inserts), 6)
            result = write(w, "101", [(t+2, 12)])
            assert result[0] == 204, result
            delta(w, "101", 1, t+60000, 8)
            assert not job.done()
            assert values(q, "101", "same", time=t/1000+60)[0]["value"][1] == "12"
            assert c.admin("backup", "--archive", root/"overlap", check=False).returncode
        finally:
            gate.unlink()
        data = json.loads(job.result(timeout=15).stdout)
        digest = hashlib.sha256((backup/"backup.json").read_bytes()).hexdigest()
        assert data["sha256"] == digest and data["tenants"] == 3, data
        assert c.admin("backup", "--archive", backup, check=False).returncode
        print("expired transfer cleaned up, concurrent writes resumed before encoding finished")
    with Cluster(binary, root/"dest", shards=4, slots=8) as c:
        def restore(node, expected=True, pin=digest):
            args = ["--digest", pin] if pin else []
            r = c.admin("restore", "--to", node, "--archive", backup, *args, check=False)
            assert (r.returncode == 0) == expected, (node, r.stderr, r.stdout)

        target = c.nodes[0]
        c.cfg["tenants"]=tenants
        c.cfg["restore_from"]=digest
        c.config()
        restore(target, False)  # source cluster identity
        c.cfg["cluster_id"] = "fresh"
        del c.cfg["restore_from"]
        c.config()
        restore(target, False, None)
        c.cfg["restore_from"]=digest
        c.config()
        restore(target, False, "7"*64)
        assert json.loads(c.admin("verify","--archive",backup,"--digest",digest).stdout)["verified"]
        catalog = backup/"catalog.bin"
        original = catalog.read_bytes()
        catalog.write_bytes(original[:-1])
        restore(target, False)
        assert c.admin("verify","--archive",backup,"--digest",digest,check=False).returncode
        catalog.write_bytes(original)
        for n in c.nodes[:2]:
            restore(n)
        for n in [*c.nodes[:2], *c.inserts, *c.selects]:
            c.start(n)
        # A read quorum alone must not activate a partly restored cluster.
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        eventually(lambda: c.processes[c.inserts[0]].poll() is None and request(q,"/api/v1/query?query=1","101")[0]==503)
        eventually(lambda: c.admin("status", check=False).returncode==0)
        restore(target, False)
        assert c.admin("preflight", check=False).returncode
        assert write(w, "101", [(t+3, 100)])[0] != 204
        restore(c.nodes[2])
        c.start(c.nodes[2])
        c.wait()
        c.admin("preflight")
        assert len(c.status()["route"]["ring"]["ranges"]) == 4
        assert values(q, "101", "same[5m]", time=t/1000+60)[0]["values"] == [[t/1000,"10"],[(t+1)/1000,"11"]]
        assert values(q, "101", "zm_delta_total", time=t/1000+60)[0]["value"][1] == "7"
        assert get(q, "101", "metadata")["zm_delta_total"][0]["help"] == "source 101"
        assert request(q,"/api/v1/query?query=same","303",epoch=1)[0] == 403
        assert write(w, "303", [(t+1,100)], 2)[0] == 403
        del c.cfg["restore_from"]
        c.cfg["tenants"][2].update(state="active",auth_epoch=3)
        c.publish(c.candidate("complete"))
        assert values(q, "303", "same", 3, time=t/1000+60)[0]["value"][1] == "4"
        assert write(w, "202", [(t+1, 14)])[0] == 204
        # Fill every virtual slot with one key. The same logical slot is
        # charged only once even when writing the three physical copies.
        for i in range(120):
            other=series({"__name__":"other","id":str(i)}, [(t+1,16)])
            code=raw(w,"202",other)[0]
            if code!=204:
                break
        assert code in (400,429),code
        delta(w, "101", 1, t+60000, 5)
        assert values(q, "101", "zm_delta_total", time=t/1000+60)[0]["value"][1] == "12"
        for n in c.nodes:
            c.stop(n,kill=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
        assert values(q, "202", "same", time=t/1000+60)[0]["value"][1] == "14"
        assert raw(w, "202", other)[0] == code
        assert values(q, "101", "zm_delta_total", time=t/1000+60)[0]["value"][1] == "12"
        print("pinned full recovery, incomplete bootstrap lockout, tenant epochs, slot reservations, Delta continuity and restart passed")



def barrier(binary, root):
    with Cluster(binary, root/"queue", shards=1, slots=2, mode="async",
                 cluster_id="barrier") as c, ThreadPoolExecutor() as pool:
        c.launch()
        w = c.urls[c.inserts[0]]
        t = int(time.time()-15)*1000
        gate, marker = pause(c, "store-0", "WAL_BUFFER")
        cut, held = root/"PAUSE_BEFORE_BACKUP_CUT", root/"WAITING_FOR_BACKUP_CUT"
        cut.touch()
        try:
            assert write(w, "101", [(t, 1)])[0] == 204
            eventually(marker.exists)
            job = pool.submit(c.admin, "backup", "--archive", root/"incomplete", check=False)
            # The other producer has already been fenced, but the volume
            # barrier cannot begin while this acknowledged job is paused.
            other = c.urls[c.inserts[1]]
            eventually(lambda: http(other + "/-/ready")[0] == 503, 3)
            assert not held.exists()
            gate.unlink()
            eventually(held.exists, 4)
            assert write(w, "101", [(t+2, 3)])[0] == 503
            c.stop(c.inserts[0], kill=True)
            c.start(c.inserts[0])
            c.ready(c.inserts[0])
            cut.unlink()
            assert job.result(timeout=10).returncode and not (root/"incomplete").exists()
            c.wait()
            assert write(other, "101", [(t+3, 4)])[0] == 204
            complete = root/"complete"
            result = json.loads(c.admin("backup", "--archive", complete).stdout)
            assert json.loads(c.admin("verify", "--archive", complete,
                                      "--digest", result["sha256"]).stdout)["verified"]
            print("asynchronous drain and writer restart during cut rejected safely")
        finally:
            gate.unlink(missing_ok=True)
            cut.unlink(missing_ok=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    args = ap.parse_args()
    with tempfile.TemporaryDirectory() as root:
        run(args.binary, Path(root))
        barrier(args.binary, Path(root))
