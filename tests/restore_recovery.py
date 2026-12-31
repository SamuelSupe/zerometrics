"""Crash before publishing a recovery image, then replay the actual backups."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from http.client import RemoteDisconnected
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import urllib.error

from multi import Cluster, control, eventually, get, raw, request, series, single, tenancy, values, write
from shared_nothing import pause
from tenant_backup import restore

SPEC = dict(id="303", name="new-target")
TOKEN = tenancy.bearer("101", scope="export")


def interrupted(q, key, proc):
    try:
        restore(q, SPEC, key, TOKEN)
    except (RemoteDisconnected, ConnectionError, urllib.error.URLError):
        pass
    assert proc.wait(timeout=8) == -signal.SIGKILL


def private(w, q):
    record = get(q, "303", "status/tenant")["record"]
    assert record["restoring"] and record["tenant"]["state"] == "creating", record
    assert request(q, "/api/v1/query?query=1", "303")[0] == 403
    assert write(w, "303", [(int(time.time()*1000), 100)])[0] == 403
    control(q, "303", "activate", 1, 400)


def overlapping_checkpoint(binary, root):
    with Cluster(binary, root, shards=1, slots=1, mode="all") as c, ThreadPoolExecutor(2) as pool:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        t = int(time.time()-10)*1000
        assert write(w, "101", [(t, 13)])[0] == 204
        slow = c.stores[1]
        gate, marker = pause(c, slow, "DATA_IMAGE_0")
        checkpoint = pool.submit(c.admin, "checkpoint")
        try:
            eventually(marker.exists, 6)
            assert write(w, "101", [(t+1, 17)])[0] == 204
            backup = pool.submit(c.admin, "backup", "--archive", root/"archive")
            # The waiting backup must never make the reader's already
            # committed suffix disappear behind the pinned checkpoint.
            assert values(q, "101", "same")[0]["value"][1] == "17"
        finally:
            gate.unlink(missing_ok=True)
        checkpoint.result()
        digest = json.loads(backup.result().stdout)["sha256"]
        c.admin("verify", "--archive", root/"archive", "--digest", digest)
        for node in c.stores:
            c.stop(node, kill=True)
        for node in c.stores:
            c.start(node)
        c.wait()
        assert values(q, "101", "sum_over_time(same[1m])")[0]["value"][1] == "30"
        c.admin("repair", "--verify-only")
        print("consistent backup and WAL suffix survived a concurrent checkpoint and RF3 restart")


def distributed(binary, root):
    archive = root/"backup"
    count = 14500
    stamp = int(time.time()-10)*1000
    with Cluster(binary, root/"source", shards=1, slots=1, mode="all") as c:
        c.launch()
        w = c.urls[c.inserts[0]]
        for base in range(0, count, 500):
            rows = b"".join(series({"__name__": "cut", "key": hashlib.sha512(str(i).encode()).hexdigest()},
                                   [(stamp, i)]) for i in range(base, base+500))
            assert raw(w, "101", rows)[0] == 204
        digest = json.loads(c.admin("backup", "--archive", archive).stdout)["sha256"]
        assert max(f.stat().st_size for f in archive.glob("*.zmt")) > (1 << 20)
        assert write(w, "101", [(stamp+1, 123)])[0] == 204
    with Cluster(binary, root/"recovery", cluster_id="fresh", shards=1, slots=1, mode="all") as c:
        c.cfg["restore_from"] = digest
        c.config()
        node = c.stores[0]
        job = subprocess.run(c.command("backup-0", "--operation", "restore", "--to", node, "--archive", archive),
                             env={**os.environ, "ZM_TEST_KILL_AT": "cluster_restore_before_publish"},
                             timeout=60, capture_output=True)
        assert job.returncode == -signal.SIGKILL, job.stderr
        assert not (c.root/node).exists()
        assert any(p.is_dir() for p in c.root.glob(".zm-recover-*"))
        for node in c.stores:
            c.admin("restore", "--to", node, "--archive", archive)
        c.launch(restored=True)
        q = c.urls[c.selects[0]]
        def check():
            assert values(q, "101", "count(cut)", time=stamp/1000)[0]["value"][1] == str(count)
            assert values(q, "101", "sum(cut)", time=stamp/1000)[0]["value"][1] == str(count*(count-1)//2)
            assert not values(q, "101", "same", time=stamp/1000+1)
        check()
        c.admin("checkpoint")
        for node in c.stores:
            c.stop(node, kill=True)
        for node in c.stores:
            c.start(node)
        c.wait()
        check()
        print("unpublished multi-frame volume stayed private through SIGKILL, retry and RF3 restart")


def unpublished_backup(binary, root):
    directory = root/"node"/"backups"
    os.environ["ZM_TEST_KILL_AT"] = "tenant_backup_before_publish"
    try:
        with single(binary, root) as (proc, q, _):
            assert write(q, "101", [(int(time.time()*1000), 73)])[0] == 204
            try:
                control(q, "101", "backup", 1)
            except (RemoteDisconnected, ConnectionError, urllib.error.URLError):
                pass
            assert proc.wait(timeout=8) == -signal.SIGKILL
    finally:
        os.environ.pop("ZM_TEST_KILL_AT", None)
    assert list(directory.rglob("*.zmt")) and not list(directory.glob("*/ROOT"))
    with single(binary, root, node_resources=dict(deletion_grace="0s")) as (_, q, _):
        assert values(q, "101", "same")[0]["value"][1] == "73"
        control(q, "101", "delete", 1)
        state = get(q, "101", "status/deletion", 2)
        assert "independent_tenant_backup" in state["blockers"], state
        control(q, "101", "purge", 2)
        eventually(lambda: get(q, "101", "status/deletion", 3)["physicalComplete"])
        assert not list(directory.rglob("*.zmt"))
    print("killed backup remained unpublished, blocked physical clearance and was reclaimed at purge")


def standalone(binary, root):
    stamp = int(time.time()*1000)
    with single(binary, root) as (_, q, _):
        assert write(q, "101", [(stamp, 45)])[0] == 204
        key = control(q, "101", "backup", 1)["backup_id"]
    os.environ["ZM_TEST_KILL_AT"] = "tenant_restore_after_install"
    try:
        with single(binary, root) as (proc, q, _):
            interrupted(q, key, proc)
    finally:
        os.environ.pop("ZM_TEST_KILL_AT", None)
    with single(binary, root) as (_, q, _):
        private(q, q)
        restore(q, SPEC, key, TOKEN)
        assert not list((root/"node"/"backups").glob(".zm-transfer-*"))
        assert values(q, "303", "same", 2)[0]["value"][1] == "45"
        print("verified unpublished standalone installation stays private through crash and idempotent retry")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    for test in (unpublished_backup, standalone, distributed, overlapping_checkpoint):
        with tempfile.TemporaryDirectory() as tmp:
            test(args.binary, Path(tmp))
