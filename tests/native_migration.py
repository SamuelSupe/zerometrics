"""Historical 0.5 snapshots on a new placement, with the source unavailable."""
import argparse
import json
from pathlib import Path
import tempfile
import time

from multi import Cluster, get, raw, series, values
from tenant_backup import delta


def exercise(binary, root):
    # Use one slot so the static quota is exact even on a different ring.
    stamp = int(time.time() - 36000) * 1000
    spec = dict(id="101", name="history", policy={"backfill_window": "1d"},
                quotas={"registered_series": 259})
    backup = root / "archive"
    with Cluster(binary, root/"source", shards=1, slots=1, mode="all") as c:
        c.cfg["tenants"] = [spec]
        c.config()
        c.launch()
        w = c.urls[c.inserts[0]]
        data = b"".join(series({"__name__": "old_count", "pod": str(i)}, [(stamp, 1), (stamp+1, i)])
                        for i in range(258))
        assert raw(w, "101", data)[0] == 204
        delta(w, "101", 1, stamp, 7)
        digest = json.loads(c.admin("backup", "--archive", backup).stdout)["sha256"]
        old = c.cfg["tenants"]

    with Cluster(binary, root/"target", cluster_id="recovered", shards=1, slots=1,
                 extra=1, mode="all") as c:
        c.cfg.update(tenants=old, restore_from=digest)
        c.cfg["storage"][-1].update(zone="new", standby=False, weight=500)
        c.config()
        for n in c.nodes:
            c.admin("restore", "--to", n, "--archive", backup)
        c.launch(restored=True)
        q, w = c.urls[c.selects[0]], c.urls[c.inserts[0]]
        delta(w, "101", 1, stamp+60000, 3)

        def check():
            assert values(q, "101", "sum(old_count)", time=stamp/1000+1)[0]["value"][1] == str(sum(range(258)))
            assert get(q, "101", "metadata")["zm_delta_total"][0]["help"] == "source 101"
            assert values(q, "101", "zm_delta_total", time=stamp/1000+61)[0]["value"][1] == "10"
            assert raw(w, "101", series({"__name__": "extra"}, [(stamp+2, 1)]))[0] == 429
        check()
        c.admin("checkpoint")
        for n in c.nodes:
            c.stop(n, kill=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
        check()
        print("fresh 0.5 ring, historical samples, full slot, metadata, Delta continuation and SIGKILL replay passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    with tempfile.TemporaryDirectory() as tmp:
        exercise(parser.parse_args().binary, Path(tmp))
