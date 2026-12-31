"""Correctness on a sparse default ring, including its first route change."""
import argparse
import json
from pathlib import Path
import tempfile
import time
from cluster import Cluster, http, eventually, write
from shared_nothing import metric, value


class Defaults(Cluster):
    def spec(self):
        data = super().spec()
        routing = data["cluster"]["routing"]
        del routing["virtual_slots"], routing["ranges"]
        return data


def run(binary, root):
    with Defaults(binary, root, clients=1, mode="all", extra=1, resources={"request_timeout_ms": 12000}) as c:
        c.cfg["storage"][-1].update(zone="z4", standby=False)
        c.config()
        for n in c.nodes:
            c.start(n, "--bootstrap")
        for g in c.inserts+c.selects:
            c.start(g)
        for n in c.processes:
            c.ready(n, timeout=120)
        t = int(time.time()-5)*1000
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        assert value(q, "absent(sync_total)", t) == "1"
        assert write(w, metric(t, 13))[0] == 204
        assert value(q, "sync_total", t) == "13"
        layout = c.status()
        assert layout["virtual_slots"] == layout["shard_count"] == layout["w3_single_failure_slots"] == 16384
        down = next(n for n in c.nodes if any(v["points"] for v in c.status(n)["slots"].values()))
        c.stop(down, kill=True)
        response = write(w, metric(t+1, 17))
        assert response[0] == 204, response
        assert value(q, "sum_over_time(sync_total[1m])", t+1) == "30"
        c.start(down)
        c.ready(down, timeout=120)
        eventually(lambda: all(http(c.urls[g]+"/-/ready")[0] == 200 for g in c.inserts+c.selects))
        result = json.loads(c.admin("repair").stdout)
        assert result["checked"] == result["verified"] == 16384
        assert result["empty_inventory"] == 16383 and result["repaired"] > 0, result
        assert value(q, "sum_over_time(sync_total[1m])", t+1) == "30"
        # The entire default universe must participate in the signed proof,
        # including the one populated slot that needed a handoff.
        c.cfg["previous"] = {n: 100 for n in c.nodes}
        c.cfg["storage"][-1]["standby"] = True
        assert json.loads(c.publish(c.candidate("drain")).stdout)["rolling"]
        assert write(w, metric(t+2, 19))[0] == 204
        del c.cfg["previous"]
        assert json.loads(c.publish(c.candidate("promote")).stdout)["coverage_digest"]
        assert value(q, "sum_over_time(sync_total[1m])", t+2) == "49"
        c.admin("repair", "--verify-only")
        print("default 16384 slots, empty read, W3 outage, verified handoff, online shrink and exact sum passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    with tempfile.TemporaryDirectory() as tmp:
        run(parser.parse_args().binary, Path(tmp))
