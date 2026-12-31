"""Exercise the rolling operator against real services and independently built executables."""
import argparse
from functools import lru_cache
import json
from pathlib import Path
import sys
import tempfile
import time

from cluster import Cluster, ROOT
from multi import values, write

sys.path.insert(0, str(ROOT / "scripts"))
from cluster_upgrade import Upgrade, options, sha  # noqa: E402


def run(current, candidate, root):
    with Cluster(current, root, shards=2, slots=4) as c:
        c.launch()
        t = int(time.time()-20)*1000
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert write(w, "101", [(t, 1)])[0] == 204
        unrelated_publish = c.candidate("concurrent")
        restarts = []
        digest = lru_cache(maxsize=None)(sha)

        class Local(Upgrade):
            def hook(self, action, node, *args):
                if action=="status":
                    if node not in c.processes:
                        return dict(node=node, active=False)
                    c.ready(node)
                    proc = c.processes[node]
                    path = Path(f"/proc/{proc.pid}/exe").resolve(strict=True)
                    return dict(node=node, ready=True, sha256=digest(path))
                assert action=="install"
                path, = args
                restarts.append((node,path))
                result = c.publish(unrelated_publish,check=False,timeout=10)
                assert result.returncode and "deployment in use" in result.stderr, result
                if node in c.processes:
                    c.stop(node)
                if self.fail==node and path==self.candidate:
                    raise RuntimeError("simulated installation failure")
                if node=="store-0":
                    n=len(restarts)+1
                    assert write(w, "101", [(t+n,n)])[0]==204
                try:
                    c.binary=str(path)
                    c.start(node)
                    c.ready(node)
                finally:
                    c.binary=current

        def operator(name,*flags,fail=None):
            op=Local(options(["--config",str(c.path),"--current",current,"--candidate",candidate,
                              "--state",str(root/name),"--hook","unused","--timeout","45",*flags]))
            op.fail=fail
            return op

        planned=operator("state").run()
        assert not restarts and planned["storage"]==sorted(c.stores)
        assert not (root/"state").exists()
        c.stop(c.stores[-1],kill=True)
        try:
            operator("blocked","--apply").run()
            raise AssertionError("cannot upgrade an unhealthy cluster")
        except RuntimeError:
            assert not restarts
        c.start(c.stores[-1])
        c.wait()
        try:
            operator("failed","--apply",fail="store-1").run()
            raise AssertionError("expected upgrade failure")
        except RuntimeError as e:
            assert str(e)=="simulated installation failure",str(e)
        assert [n for n,_ in restarts]==["store-0","store-1","store-1","store-0"]
        assert json.loads((root/"failed").read_text())["phase"]=="rolled-back"
        assert json.loads(c.admin("preflight").stdout)["generation"] == 1
        assert values(q,"101","sum_over_time(same[1m])",time=t/1000+19)[0]["value"][1]=="8"
        print("offline member blocked, concurrent publish denied, failed second restart rolled back")
        result=operator("state","--apply").run()
        assert result["phase"]=="completed" and result["touched"]==result["order"]
        c.wait()
        assert write(w,"101",[(t+1000,41)])[0]==204
        assert values(q,"101","same",time=t/1000+10)[0]["value"][1]=="41"
        stale=operator("state","--rollback")
        status=stale.hook
        def unrelated(action, node, *args):
            if action=="status" and node==c.stores[0]:
                return dict(node=node,ready=True,sha256="9"*64)
            return status(action,node,*args)
        stale.hook=unrelated
        before=len(restarts)
        try:
            stale.run()
            raise AssertionError("cannot replace a subsequent release")
        except RuntimeError as e:
            assert "unexpected binary" in str(e)
        assert before==len(restarts) and json.loads(c.admin("preflight").stdout)["generation"] == 1
        assert operator("state","--rollback").run()["phase"]=="rolled-back"
        c.wait()
        assert values(q,"101","same",time=t/1000+10)[0]["value"][1]=="41"
        assert json.loads(c.admin("preflight").stdout)["generation"] == 1
        print("two compatible binaries, rolling RF3 storage, gateways, durable reverse rollback passed")


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--binary",required=True)
    p.add_argument("--candidate",required=True)
    args=p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(args.binary,args.candidate,Path(tmp))
