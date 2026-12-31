"""Check cancellation against a stalled S3 request and provider history on purge."""
import argparse
import contextlib
import json
from http.client import HTTPConnection
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from urllib.parse import urlencode, urlparse

from multi import Cluster, control, eventually, get, request, single, tenancy, values, write
from objects import minio_server, ready, settings, status, telemetry, verify


@contextlib.contextmanager
def paused(docker, name):
    def run(op):
        subprocess.run([*docker, op, name], stdout=subprocess.DEVNULL, timeout=10, check=True)
    run("pause")
    try:
        yield
    finally:
        run("unpause")


def cancellation(binary, root, clustered=True, slots=1):
    with minio_server(root) as (store, docker, name), contextlib.ExitStack() as stack:
        cfg = settings(store)
        cfg["node_resources"].update(index_cache_mib=0, disk_cache_gib=0, cold_read_concurrency=slots)
        cfg["tenants"][0]["quotas"] = dict(concurrent_queries=2, cold_read_concurrency=slots,
                                             cold_read_requests=128*slots, query_queue_timeout_ms=100)
        if clustered:
            # Saturate the user scan permits. Four slots also put concurrent
            # credit requests on each select-to-storage stream.
            c = stack.enter_context(Cluster(binary, root, shards=slots, slots=slots,
                                            resources=dict(query_concurrency=2*slots)))
            # Both readers use select-0. Reserve two queries in its static
            # share so the second actually joins the paused S3 download.
            cfg["tenants"][0]["quotas"]["concurrent_queries"] = 2 * len(c.selects)
            c.cfg.update(cfg)
            c.config()
            c.launch()
            w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
            stores = [c.urls[n] for n in c.stores]
        else:
            cfg["checkpoint_interval"] = "100ms"
            _, q, _ = stack.enter_context(single(binary, root, **cfg))
            w, stores = q, []

        def set_state(op, epoch):
            if not clustered:
                control(q, "101", op, epoch)
                return
            tenant = c.cfg["tenants"][0]
            tenant.update(auth_epoch=epoch+1, state="frozen" if op == "freeze" else "active")
            c.publish(c.candidate(op))
            # Tenant 101's previous token is now revoked.
            eventually(lambda: get(q, "202", "status/cluster")["complete"])

        end = int(time.time())*1000
        telemetry(w, end, "101", 1)
        copies = len(stores)*slots or 1

        def replicas():
            state = status(q)
            shards = [r for s in state.get("shards", [state]) for r in s.get("replicas", [s])]
            assert len(shards) == copies, shards
            assert all(not s["repairRequired"] and not s["cacheBytes"] for s in shards), shards
            return shards

        # Eviction is independent. Measuring after only the first owner's
        # cut can mix local reads and S3 requests in the baseline.
        eventually(lambda: all(s["objects"] and all(t["windows"] == t["remoteOnly"]
                               for t in s["tiers"]) for s in replicas()), 25)

        def counters(key="requests"):
            return sum(s[key] for s in replicas())

        def stalled(labels=False, shared=False):
            key = "joinedReads" if shared else "requests"
            count = counters(key)
            conn = HTTPConnection(urlparse(q).netloc, timeout=6)
            params = urlencode(dict(query="temp:zm:short:count", time=end/1000, timeout="25s"))
            path = "/api/v1/query?" + params
            if labels:
                path = "/api/v1/label/zone/values?" + urlencode({
                    "match[]": "temp:zm:short:count", "start": (end-1000)/1000, "end": end/1000})
            conn.request("GET", path, headers=tenancy.headers("101"))
            eventually(lambda: counters(key) >= count + copies, 3)
            return conn

        def released():
            return all(b"\nzerometrics_read_snapshots 0\n" in request(url, "/metrics", "202")[2]
                       for url in stores)

        start = counters()
        expected = values(q, "101", "temp:zm:short:count", time=end/1000)
        n = counters() - start
        assert n > 0 and len(expected) == 2
        start = counters()
        with paused(docker, name):
            owner = stalled()
            other = stalled(shared=True)
            owner.close()
            eventually(lambda: get(q, "101", "status/usage")["ledger"]["concurrentQueries"] == 1, 3)
            assert counters() - start == copies
        try:
            response = other.getresponse()
            assert response.status == 200 and json.load(response)["data"]["result"] == expected
            physical = counters() - start
            assert physical == n, (physical, n, [(s.get("node"), s["requests"], s["joinedReads"])
                                                for s in replicas()])
        finally:
            other.close()
        if clustered:
            ledger = get(q, "101", "status/usage")["ledger"]
            assert ledger["chargedRequestsTotal"] == counters("approvedRequests") == counters() == 2*n
            assert ledger["chargedColdBytesTotal"] == counters("approvedBytes") == counters("downloadedBytes")
        with paused(docker, name):
            stalled().close()
            eventually(lambda: get(q, "101", "status/usage")["ledger"]["concurrentQueries"] == 0, 3)
            eventually(released, 3)
            eventually(lambda: counters("inFlightReads") == 0, 3)
            # The next read needs all I/O permits from the cancelled read.
            conn = stalled(labels=not clustered)
            try:
                now = int(time.time()*1000)
                assert write(w, "202", [(now, 71)])[0] == 204
                assert values(q, "202", "same", time=now/1000)[0]["value"][1] == "71"
                start = time.monotonic()
                set_state("freeze", 1)
                elapsed = time.monotonic()-start
                response = conn.getresponse()
                assert response.status in (403, 503), (response.status, response.read()[:200], elapsed)
                assert elapsed < 5, ("freeze waited for stalled backend", elapsed)
            finally:
                conn.close()
            eventually(released, 3)
            assert request(q, "/api/v1/query?query=1", "101", epoch=1)[0] == 403
            assert request(q, "/api/v1/query?query=1", "101", epoch=2)[0] == 403
        set_state("activate", 2)
        assert get(q, "101", "status/usage", 3)["ledger"]["concurrentQueries"] == 0
        verify(q, end, "101", 1, 3)
        state = status(q, epoch=3)
        assert all(not s["repairRequired"] for s in state.get("shards", [state]))
        print("RF3" if clustered else "standalone",
              "shared read survives owner disconnect, last cancellation and freeze free S3 permits")


def retention(binary, root):
    with minio_server(root) as (store, docker, name):
        def mc(*args):
            return subprocess.run([*docker, "exec", name, "mc", "--config-dir", "/tmp/mc", *args],
                                  check=True, timeout=20, stdout=subprocess.PIPE).stdout

        mc("version", "enable", "local/zmarchive")
        cfg = settings(store)
        cfg["checkpoint_interval"] = "100ms"
        cfg["node_resources"].update(deletion_grace="0s", backup_dir=str(root/"backup"))
        with single(binary, root, **cfg) as (_, q, _):
            end = int(time.time())*1000
            for tenant, factor in (("101", 1), ("202", 2)):
                telemetry(q, end, tenant, factor)
            try:
                eventually(lambda: ready(q, "101") and ready(q, "202"), 25)
            except AssertionError:
                print(status(q, "101"), status(q, "202"))
                raise
            spec = cfg["tenants"][0]
            key = control(q, "101", "backup", 1)["backup_id"]
            control(q, "101", "update", 1, tenant=dict(spec, retention_hold=True))
            control(q, "101", "delete", 2)
            assert "retention_hold" in get(q, "101", "status/deletion", 3)["blockers"]
            control(q, "101", "purge", 3, 400)
            control(q, "101", "cancel-delete", 3)
            control(q, "101", "update", 4, tenant=dict(spec, state="frozen", retention_hold=False))
            control(q, "101", "activate", 5)
            verify(q, end, "101", 1, 6)
            control(q, "101", "delete", 6)
            control(q, "101", "purge", 7)

            def blockers():
                state = get(q, "101", "status/deletion", 8)
                assert state["logicalInaccessible"] and not state["physicalComplete"], state
                return set(state["blockers"])

            eventually(lambda: "object_versions" in blockers(), 20)
            # Only the provider may remove historical versions. Scope this to
            # the disposable fixture's first tenant, never to the whole bucket.
            prefix = "local/zmarchive/cold/test-standalone/tenants/101/shards/"
            assert b".zmo" in mc("ls", "--recursive", "--versions", prefix)
            mc("rm", "--recursive", "--force", "--versions", prefix)
            eventually(lambda: get(q, "101", "status/tenant", 8)["record"]["tenant"]["state"] == "purged", 20)
            assert blockers() == {"independent_tenant_backup"}
            bundle = root/"backup"/key
            assert (bundle/"ROOT").is_file()
            shutil.rmtree(bundle)
            eventually(lambda: get(q, "101", "status/deletion", 8)["physicalComplete"])
            verify(q, end, "202", 2)
            print("retention hold, S3 versions and independent backup each block physical clearance")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        cancellation(args.binary, Path(tmp), clustered=False)
    with tempfile.TemporaryDirectory() as tmp:
        cancellation(args.binary, Path(tmp), slots=4)
    for scenario in (cancellation, retention):
        with tempfile.TemporaryDirectory() as tmp:
            scenario(args.binary, Path(tmp))
