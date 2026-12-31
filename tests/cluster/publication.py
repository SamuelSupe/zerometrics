"""Signed generations, interrupted rollout, stale mounts and entry shares."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import time

import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cluster import Cluster, eventually, http
from generations import verify
from multi import request, values, write
import tenancy


def mounted(c, data):
    dest = c.root / "config-map"
    dest.write_bytes(data)
    link = c.root / "update"
    link.symlink_to(dest)
    link.replace(c.path)


def interrupt(c, candidate, phase):
    gate, hit = [c.root / (prefix + phase) for prefix in ("PAUSE_BEFORE_", "WAITING_FOR_")]
    gate.touch()
    proc = subprocess.Popen(c.command("admin-0", "--operation", "publish",
                            "--signing-key", c.secret, "--next-config", candidate,
                            "--output", candidate.with_suffix(".active")),
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        def reached():
            assert proc.poll() is None, proc.communicate()
            return hit.exists()
        eventually(reached, 8)
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        gate.unlink()
        hit.unlink(missing_ok=True)


def interrupted(binary, root):
    with Cluster(binary, root, shards=2, slots=2, cluster_id="publish") as c:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t = int(time.time()-50)*1000
        original = c.path.read_bytes()
        assert write(w, "101", [(t, 3)])[0] == 204
        c.cfg["tenants"].append(dict(id="202", name="new"))
        proposal = c.candidate("second")
        c.cfg["tenants"][-1]["name"] = "different"
        fork = c.candidate("fork")
        c.cfg["tenants"][-1]["name"] = "new"
        # Failed preflight does not strand a partial vote.
        c.stop(c.nodes[1], kill=True)
        assert c.publish(fork, check=False, timeout=12, flags=("--require-all",)).returncode
        assert not list(root.glob(".zm-state-*/pending.json"))
        c.start(c.nodes[1])
        c.wait()
        interrupt(c, proposal, "STAGED")
        assert write(w, "101", [(t+1, 5)])[0] == 204
        assert c.publish(fork, check=False, timeout=12).returncode
        assert not fork.with_suffix(".active").exists()
        for n in (c.selects[0], c.nodes[0]):
            c.stop(n, kill=True)
            c.start(n)
        c.wait()
        # A valid but unendorsed proposal on the projected path is inert.
        mounted(c, proposal.read_bytes())
        time.sleep(.55)
        assert c.status()["generation"] == 1
        mounted(c, original)
        interrupt(c, proposal, "FENCED")
        for n in (c.inserts[0], c.nodes[1]):
            c.stop(n, kill=True)
            c.start(n)
            eventually(lambda: http(c.urls[n]+"/-/ready")[0] == 503)
        assert write(w, "101", [(t+2, 7)])[0] == 503
        interrupt(c, proposal, "GATEWAYS")
        receipt = proposal.with_suffix(".active")
        assert receipt.exists()
        assert all(yaml.safe_load((root/(".zm-state-"+n)/"active.yaml").read_bytes())
                   ["cluster"]["generation"] == 2 for n in c.nodes)
        assert http(q+"/api/v1/query?query=1")[0] == 503
        # A projected partial receipt must not release a fenced gateway,
        # even when every storage has already switched to the successor.
        assert not yaml.safe_load(receipt.read_bytes())["activation"]["completed"]
        mounted(c, receipt.read_bytes())
        time.sleep(.6)
        for name in c.inserts + c.selects:
            assert http(c.urls[name]+"/-/ready")[0] == 503
        assert http(q+"/api/v1/query?query=1")[0] == 503
        mounted(c, original)
        c.publish(proposal)
        assert yaml.safe_load(receipt.read_bytes())["activation"]["completed"]
        verify(c, 2)
        assert values(q,"101","sum_over_time(same[5m])",time=t/1000+5)[0]["value"][1]=="8"
        assert write(w, "202", [(t+3, 11)])[0] == 204
        good = c.path.read_bytes()
        altered = yaml.safe_load(good)
        altered["cluster"]["storage_nodes"][0]["weight"] = 15
        for invalid in (original, b"cluster: [", yaml.safe_dump(altered).encode(), fork.read_bytes()):
            mounted(c, invalid)
            time.sleep(.35)
            assert c.status()["generation"] == 2
            assert values(q, "202", "same", time=t/1000+4)[0]["value"][1] == "11"
        c.stop(c.selects[0], kill=True)
        c.start(c.selects[0])
        c.ready(c.selects[0])
        assert c.status()["generation"] == 2
        mounted(c, good)
        assert not list(root.glob(".zm-state-*/pending.json"))
        print("stage conflict, three publisher crashes, projected partial receipt and durable rollback protection passed")


def policy(binary, root):
    with Cluster(binary, root, shards=1, slots=2, cluster_id="policy-5") as c:
        key = Ed25519PrivateKey.generate()
        pub = root/"production.pub"
        pub.write_bytes(key.public_key().public_bytes_raw())
        prod = dict(id="202", name="prod", quotas=dict(samples_per_second=2),
                    authentication=dict(type="jwt", public_key=str(pub)))
        c.cfg["tenants"].append(prod)
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t = int(time.time()-50)*1000
        assert write(w, "202", [(t, 2)])[0] in (401,403)
        with tenancy.issuer(key):
            assert write(w,"202",[(t,3),(t+1,4)])[0]==429
            assert write(w,"202",[(t,3)])[0]==204
            assert write(c.urls[c.inserts[1]],"202",[(t+1,4)])[0]==204
        # A second process cannot spend this identity's share, even with
        # different HTTP, gRPC and state locations.
        dup = subprocess.run(c.command(c.inserts[0], "--node-state-dir", root/"second",
                            "--http-addr", "127.0.0.1:0", "--grpc-addr", "127.0.0.1:0"),
                            capture_output=True, text=True, timeout=8)
        assert dup.returncode and "duplicate live instance" in dup.stderr, dup
        c.cfg.update(quota_strategy="elastic_local", burst_percent=100)
        c.publish(c.candidate("elastic"))
        verify(c, 2)
        with tenancy.issuer(key):
            assert write(w,"202",[(t+2,5),(t+3,6)])[0]==204
            assert write(w,"101",[(t+1,7)])[0] in (401,403)
            assert len(values(q,"202","same[5m]",time=t/1000+4)[0]["values"])==4
        prod["enabled"]=False
        assert c.sign(root/"stale.yaml",c.path,check=False).returncode
        prod["auth_epoch"]=2
        c.publish(c.candidate("freeze"))
        with tenancy.issuer(key):
            for i in (1,2):
                assert write(w,"202",[(t+5,8)],i)[0]==403
                assert request(q,"/api/v1/query?query=same","202",epoch=i)[0]==403
        prod.update(auth_epoch=3, enabled=True, revoked_subjects=["test-runner"])
        c.publish(c.candidate("revoke"))
        with tenancy.issuer(key):
            assert write(w,"202",[(t+5,8)],3)[0] in (401,403)
            headers = tenancy.headers("202",3,sub="other")
            code,_,data = http(q+"/api/v1/query?query=same",None,headers,auth=False)
            assert code == 200 and json.loads(data)["data"]["result"][0]["value"][1]=="6"
        assert write(w,"101",[(t,20)])[0]==204
        print("signed tenant key isolation, unique shares, elastic burst, epoch freeze and revocation passed")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    args = ap.parse_args()
    with tempfile.TemporaryDirectory() as work:
        interrupted(args.binary, Path(work)/"interrupt")
        policy(args.binary, Path(work)/"policy")
