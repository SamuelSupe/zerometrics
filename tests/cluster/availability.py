"""Route publication under faults. Every request is checked for its exact answer."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import time
import yaml

from cluster import Cluster, eventually, http, write
from generations import verify
from publication import interrupt
from shared_nothing import isolated, metric, value
import multi


def offline(binary, root):
    with Cluster(binary, root, shards=2, slots=4, extra=1, mode="all") as c:
        for i, node in enumerate(c.cfg["storage"]):
            node.update(standby=False, zone=str(i))
        c.config()
        c.launch()
        t = int(time.time()-10)*1000
        w,q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert write(w, metric(t, 3))[0] == 204
        # A private, stale ConfigMap cannot be repaired by a shared mount.
        parent = root/"old.yaml"
        parent.write_bytes(c.path.read_bytes())
        (root/"old.pub").write_bytes(c.public.read_bytes())
        old = c.inserts[1], c.selects[1]
        def stale(name):
            path = c.path
            try:
                c.path = parent
                c.start(name)
            finally:
                c.path = path
        for name in old:
            c.stop(name,kill=True)
            stale(name)
            c.ready(name)
        missing, second = c.nodes[-2:]
        c.stop(missing,kill=True)
        c.stop(second,kill=True)
        c.cfg["tenants"].append(dict(id="202", name="tenant-b"))
        draft = c.candidate("additional")
        assert c.publish(draft,check=False,timeout=12).returncode
        assert not draft.with_suffix(".active").exists()
        assert not list(root.glob(".zm-state-*/pending.json"))
        c.start(second)
        c.ready(second)
        outcome = json.loads(c.publish(draft,flags=("--isolate", ",".join(old))).stdout)
        assert set(outcome["isolated"]) == {missing,*old}, outcome
        assert write(w, metric(t+1000, 7))[0] == 204
        assert multi.write(w, "202", [(t,29)])[0] == 204
        assert value(q, "sum_over_time(sync_total[1m])", t+2000) == "10"
        stale(missing)
        eventually(lambda: http(c.urls[missing]+"/-/healthy")[0] == 200)
        # The old storage can report its identity for catch-up but a
        # minority of old peers cannot make the storage ready again.
        for name in [missing,*old]:
            assert http(c.urls[name]+"/-/ready")[0] == 503
        # A platform token issued under the old tenant policy must not
        # open a stale storage's diagnostics after the completed receipt.
        for endpoint in ("/api/v1/status/cluster", "/metrics"):
            assert http(c.urls[missing]+endpoint)[0] == 503, endpoint
        assert write(c.urls[old[0]],metric(t+2000,11))[0] == 503
        for expr in ("1","sync_total","absent(sync_total)"):
            ans = http(c.urls[old[1]]+"/api/v1/query?query="+expr)
            assert ans[0]==503, ans
        # Even an old process restarted next to its one old storage must fail closed.
        c.stop(old[1],kill=True)
        stale(old[1])
        eventually(lambda: http(c.urls[old[1]]+"/-/healthy")[0] == 200)
        assert http(c.urls[old[1]]+"/api/v1/query?query=1")[0] == 503
        new = c.path
        c.path = parent
        for name in [missing, old[0]]:
            c.admin("catch-up", "--to", name, "--next-config", new)
        c.path = new
        # The isolated reader also accepts a completed receipt delivered
        # by replacing its mounted symlink, without an admin connection.
        projected = root/"updated-config"
        projected.symlink_to(new)
        projected.replace(parent)
        c.wait()
        verify(c,2)
        c.admin("repair")
        c.admin("repair","--verify-only")
        assert value(c.urls[old[1]], "sum_over_time(sync_total[1m])", t+2000) == "10"
        assert multi.values(c.urls[old[1]],"202","same")[0]["value"][1]=="29"
        print("minority blocked, offline storage isolated, stale reader/writer fenced, W3 continued, signed rejoin and repair passed")


def expired_hop(binary, root):
    # A disconnected machine can miss a complete lease interval. A signed
    # intermediate hop must be usable for recovery but never for serving.
    with Cluster(binary, root, shards=1, slots=1, extra=1, mode="all") as c:
        c.cfg["storage"][-1].update(standby=False, zone="extra")
        c.config()
        c.launch()
        current = c.path
        def save(name):
            path = root/name
            path.write_bytes(current.read_bytes())
            path.with_suffix(".pub").write_bytes(c.public.read_bytes())
            return path
        t = int(time.time()-10)*1000
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert write(w, metric(t, 11))[0] == 204
        missing = c.selects[1], c.nodes[0]
        initial = save("initial.yaml")
        for name in missing:
            c.stop(name, kill=True)
        c.cfg["lease_seconds"] = 20
        for key in ("short", "next"):
            result = json.loads(c.publish(c.candidate(key)).stdout)
            assert result["completed"] and set(result["isolated"]) == set(missing), result
            if key == "short":
                short = save("intermediate.yaml")
                del c.cfg["lease_seconds"]
        expiry = yaml.safe_load(short.read_text())["cluster"]["valid_until"]
        eventually(lambda: time.time() > expiry, 25)
        assert write(w, metric(t+1000, 13))[0] == 204
        c.path = initial
        for name in missing:
            c.start(name)
            eventually(lambda: http(c.urls[name]+"/-/healthy")[0] == 200)
            c.admin("catch-up", "--to", name, "--next-config", short)
            assert http(c.urls[name]+"/-/ready")[0] == 503
        assert http(c.urls[missing[0]]+"/api/v1/query?query=1")[0] == 503
        assert http(c.urls[missing[1]]+"/metrics")[0] == 503
        assert value(q, "sum_over_time(sync_total[1m])", t+1000) == "24"
        c.path = short
        for name in reversed(missing):
            c.admin("catch-up", "--to", name, "--next-config", current)
        c.path = current
        c.wait()
        c.admin("repair")
        c.admin("repair", "--verify-only")
        assert value(c.urls[missing[0]], "sum_over_time(sync_total[1m])", t+1000) == "24"
        print("expired intermediate receipt advanced only management, storage and reader rejoined after renewal")


def stage_loss(binary, root):
    # Fail a participant after the durable votes, as opposed to a node
    # already absent from the preflight. No publisher retry is needed.
    with Cluster(binary, root, shards=1, slots=1, extra=1, mode="all") as c:
        c.cfg["storage"][-1].update(standby=False, zone="extra")
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t = int(time.time()-15)*1000
        assert write(w, metric(t, 11))[0] == 204
        c.cfg["tenants"].append(dict(id="202", name="new-tenant"))
        draft = c.candidate("tenant")
        gate = root/"PAUSE_BEFORE_STAGED"
        gate.touch()
        with ThreadPoolExecutor() as pool:
            publish = pool.submit(c.publish, draft, timeout=35)
            try:
                eventually((root/"WAITING_FOR_STAGED").exists, 6)
                down = c.nodes[1]
                c.stop(down, kill=True)
                assert write(w, metric(t+1000, 13))[0] == 204
            finally:
                gate.unlink(missing_ok=True)
            receipt = json.loads(publish.result().stdout)
        assert receipt["isolated"] == [down] and receipt["completed"], receipt
        assert multi.write(w, "202", [(t+2000, 17)])[0] == 204
        assert value(q, "sum_over_time(sync_total[5m])", t+2000) == "24"
        c.start(down)
        c.wait()
        verify(c, 2)
        c.admin("repair")
        c.admin("repair", "--verify-only")
        assert multi.values(q, "202", "same", time=t/1000+2)[0]["value"][1] == "17"
        print("single publication completed after storage loss between durable vote and policy fence")


def resume(binary, root):
    # A voter can disappear *after* it switched, leaving an unsealed
    # parent on disk. A reader may disappear before it switched.
    with Cluster(binary, root, shards=2, slots=4, extra=2, mode="all") as c:
        for i, n in enumerate(c.cfg["storage"]):
            n.update(standby=i>=4, zone=f"z{i}")
        c.config()
        c.launch()
        t = int(time.time()-30)*1000
        w,q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert write(w, metric(t, 3))[0]==204
        old = root/"pinned.yaml"
        old.write_bytes(c.path.read_bytes())
        old.with_suffix(".pub").write_bytes(c.public.read_bytes())
        c.cfg["previous"]={n:100 for n in c.nodes[:-1]}
        c.cfg["storage"][-1]["standby"] = False
        draft = c.candidate("expand")
        receipt = draft.with_suffix(".active")
        interrupt(c,draft,"GATEWAYS")
        assert not yaml.safe_load(receipt.read_bytes())["activation"]["completed"]
        assert c.sign(root/"too-soon.yaml",receipt,check=False).returncode
        offline = c.nodes[0], c.selects[1]
        for n in offline:
            c.stop(n,kill=True)
        # A brand new local directory must not make an unfinished
        # activation usable as an initial deployment. Only the publisher
        # may install that intermediate document over a durable stage.
        mounted = c.path
        try:
            c.path = receipt
            fresh = root/"fresh-reader"
            boot = c.start(offline[1], "--config-public-key", c.public,
                           "--node-state-dir", fresh)
            eventually(lambda: boot.poll() is not None or (fresh/"active.yaml").exists())
            assert boot.poll() not in (None, 0), "started on a partial receipt"
            assert not (fresh/"active.yaml").exists()
        finally:
            c.stop(offline[1], kill=True)
            c.path = mounted
        assert c.publish(draft,flags=("--require-all",),check=False,timeout=12).returncode
        assert write(w, metric(t+1000, 5))[0]==204
        result = json.loads(c.publish(draft).stdout)
        assert result["completed"] and set(result["isolated"]) == set(offline),result
        assert write(w, metric(t+2000, 7))[0]==204
        assert value(q, "sum_over_time(sync_total[1m])", t+3000)=="15"
        now, c.path = c.path, old
        overlap = root/f".zm-state-{offline[0]}"/"overlap.yaml"
        assert overlap.is_file()
        for n in offline:
            c.start(n)
            eventually(lambda: http(c.urls[n]+"/-/healthy")[0]==200)
            c.admin("catch-up","--to",n,"--next-config",receipt)
        c.path = now
        assert not overlap.exists()
        c.wait()
        verify(c,2)
        del c.cfg["previous"]
        c.publish(c.candidate("promote"))
        verify(c,3)
        assert value(c.urls[offline[1]], "sum_over_time(sync_total[1m])", t+3000)=="15"
        print("post-vote loss, protected unfinished receipt, failed reader isolation, unsealed storage rejoin and promotion passed")


def online(binary, root, mode):
    with Cluster(binary, root, shards=2, slots=8, extra=1, mode=mode) as c:
        c.cfg["storage"][-1]["zone"] = "fourth"
        c.config()
        c.launch()
        gateways = [*c.inserts,*c.selects]
        pids = {n:c.processes[n].pid for n in gateways}
        t = int(time.time()-30)*1000
        written = []
        def cycle():
            i = len(written)
            w = c.inserts[i%2]
            response = write(c.urls[w],metric(t+i, i+1))
            assert response[0]==204,(i, w, response)
            if mode=="async":
                c.wait_ingress(w)
            written.append(i+1)
            for n in c.selects:
                result = value(c.urls[n],"sum_over_time(sync_total[5m])",t+i)
                assert result == str(sum(written)), (i,n,result,written)
        cycle()
        c.cfg["storage"][-1]["standby"] = False
        c.cfg["previous"] = {n:100 for n in c.stores}
        c.cfg["shard_count"]=8
        expand = c.candidate("expand")
        # The publisher can die after all storage processes switch but while
        # every reader and writer is still using its predecessor.
        interrupt(c,expand,"GATEWAYS")
        cycle()
        c.wait_journals()
        c.stop(c.nodes[0],kill=True)
        c.start(c.nodes[0])
        c.ready(c.nodes[0])
        if mode == "async":
            # The old gateway can have a negative health observation even
            # after the restarted store is ready. Hold exactly one link down
            # until that observation is certain, then write immediately.
            w = c.inserts[0]
            with isolated(c, w, c.nodes[0]):
                eventually(lambda: not c.status(w)["complete"])
                assert write(c.urls[w], metric(t+2, 300))[0] == 503
        cycle()
        assert json.loads(c.publish(expand).stdout)["rolling"]
        verify(c,2)
        cycle()
        del c.cfg["previous"]
        promote = c.candidate("promote")
        # Pause a query after pinning. New readers must see a subsequent
        # commit while this earlier evaluation holds the old storage leases.
        links = root/"links"/c.selects[0]
        links.mkdir(parents=True,exist_ok=True)
        before = sum(written)
        gate = links/"PAUSE_BEFORE_PINNED"
        gate.touch()
        with ThreadPoolExecutor() as pool:
            pinned = pool.submit(value,c.urls[c.selects[0]],"sum_over_time(sync_total[5m])", t+9000)
            try:
                eventually((links/"WAITING_FOR_PINNED").exists,6)
                switch = pool.submit(interrupt,c,promote,"WRITERS")
                eventually(lambda: c.status(c.selects[0])["generation"] == 3, 6)
                i = len(written)
                assert write(c.urls[c.inserts[0]],metric(t+i,i+1))[0]==204
                if mode=="async":
                    c.wait_ingress(c.inserts[0])
                written.append(i+1)
                assert value(c.urls[c.selects[1]],"sum_over_time(sync_total[5m])",t+9000)==str(sum(written))
                assert not switch.done() and not pinned.done()
                gate.unlink()
                assert pinned.result(timeout=6) == str(before)
                switch.result(timeout=6)
            finally:
                gate.unlink(missing_ok=True)
        # Disconnect the administrator with new readers and old dual writers.
        assert c.status(c.inserts[0])["generation"] == 2
        assert c.status(c.selects[0])["generation"] == 3
        cycle()
        assert json.loads(c.publish(promote).stdout)["coverage_digest"]
        verify(c,3)
        cycle()
        c.cfg["previous"] = {n:100 for n in c.nodes}
        c.cfg["storage"][-1]["standby"] = True
        c.cfg["shard_count"]=2
        for n,phase in [(4,"drain"),(5,"shrink")]:
            if phase=="shrink":
                del c.cfg["previous"]
            change = c.candidate(phase)
            with ThreadPoolExecutor() as pool:
                switching = pool.submit(c.publish,change)
                while not switching.done():
                    cycle()
                    time.sleep(.04)
                assert json.loads(switching.result().stdout)["rolling"]
            verify(c,n)
            cycle()
        assert not list(root.glob(".zm-state-*/overlap.yaml"))
        for g in gateways:
            assert c.processes[g].pid == pids[g]
        c.admin("repair")
        c.admin("repair","--verify-only")
        c.wait_journals()
        for n in c.nodes:
            c.stop(n,kill=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
        cycle()
        print(mode,"route resize with ongoing exact reads/writes, publisher loss, storage replay and no listener restart passed")


if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--binary",required=True)
    p.add_argument("--mode",default="all")
    p.add_argument("--only",choices=["offline","online","resume","stage","expired"])
    a = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        if a.only in (None, "offline"):
            offline(a.binary,Path(tmp)/"offline")
        if a.only in (None, "expired"):
            expired_hop(a.binary,Path(tmp)/"expired")
        if a.only in (None,"stage"):
            stage_loss(a.binary,Path(tmp)/"stage")
        if a.only in (None,"resume"):
            resume(a.binary,Path(tmp)/"resume")
        if a.only in (None,"online"):
            online(a.binary,Path(tmp)/"online",a.mode)
