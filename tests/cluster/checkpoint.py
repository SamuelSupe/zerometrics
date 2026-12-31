"""A process dies with a sealed image on either side of publishing its WAL offset."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import time

from cluster import eventually, write
from shared_nothing import clean, cluster, counters, metric, pause, value


def check(binary, root):
    with cluster(binary, root, "cuts", mode="all") as c, ThreadPoolExecutor() as pool:
        c.launch()
        node = c.nodes[-1]
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t = int(time.time()-15)*1000
        for i, stage in enumerate(("CUT_COMMIT", "CUT_ACK"), 1):
            stamp = t + i * 1000
            assert write(w, metric(stamp, i))[0] == 204
            before = c.status(node)["slots"]["0"]["checkpoint"]
            gate, marker = pause(c, node, stage)
            job = pool.submit(c.admin, "checkpoint", "--shard", 0, "--admin-timeout", "2s", check=False)
            try:
                eventually(marker.exists, 4)
                want = int(marker.read_text())
                assert want > before, (stage, before, want)
                c.stop(node, kill=True)
                assert job.result(timeout=6).returncode != 0
            finally:
                gate.unlink(missing_ok=True)
            if stage == "CUT_ACK" and c.cfg.get("grouped_log"):
                # The new pointer is durable but the old rows remain. Lose
                # the first attempt to reclaim them following recovery.
                gate, marker = pause(c, node, "WAL_TRIM_SYNC")
                try:
                    c.start(node)
                    eventually(marker.exists, 8)
                    assert int(marker.read_text()) == 1
                    c.stop(node, kill=True)
                finally:
                    gate.unlink(missing_ok=True)
            c.start(node)
            c.wait()
            expected = before if stage == "CUT_COMMIT" else want
            eventually(lambda: c.status(node)["slots"]["0"]["checkpoint"] == expected)
            eventually(lambda: counters(c.urls[node], "storage_wal_retiring_slots") == (0,))
            clean(c)
            assert value(q, "count_over_time(sync_total[1m])", stamp) == str(i)
            assert value(q, "sync_total", stamp) == str(i)
        c.admin("checkpoint")
        clean(c)
        print("pre/post publish SIGKILL recovered the exact checkpoint and WAL prefix without repair")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.binary, Path(tmp))
