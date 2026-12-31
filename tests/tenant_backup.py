"""Independent local tenant snapshots and offline cluster restore into new RF3 volumes."""
import argparse
import contextlib
import json
from pathlib import Path
import tempfile
import time

from multi import Cluster, control, eventually, get, otlp, request, single, tenancy, values, write
from objects import minio, ready, settings, telemetry, verify


def delta(w, tenant, epoch, t, value, *, start=None):
    msg = otlp.delta(t * 10**6, value)
    metric = msg.resource_metrics[0].scope_metrics[0].metrics[0]
    if start is not None:
        metric.sum.data_points[0].start_time_unix_nano = start * 10**6
    metric.description = "source " + ("101" if tenant == "303" else tenant)
    res = request(w, "/v1/metrics", tenant, msg.SerializeToString(), epoch, **{"Content-Type": "application/x-protobuf"})
    assert res[0] == 200 and not res[2], res


def restore(q, spec, key, token=None, expected=200):
    body = dict(backup_id=key, source_tenant="101", tenant=spec, reason="exercise per-tenant DR")
    headers = {"X-ZM-Source-Authorization": "Bearer " + token} if token else {}
    code, _, data = request(q, "/api/v1/admin/tenant/restore", spec["id"], json.dumps(body).encode(), 0,
                            "restore", **headers)
    assert code == expected, (code, data[:250], expected)
    if expected == 200:
        assert json.loads(data)["data"]["auth_epoch"] == 2


def check(q, end, original, continuation):
    assert original == verify(q, end, "303", 1, 2)
    assert get(q, "303", "metadata", 2)["zm_delta_total"][0]["help"] == "source 101"
    for tenant, name, epoch, expected in [
        ("303", "zm_delta_total", 2, "14"), ("303", "same", 2, "15"), ("202", "same", 1, "85")
    ]:
        rows = values(q, tenant, name, epoch, time=continuation/1000)
        assert len(rows) == 1 and rows[0]["value"][1] == expected, (tenant, name, rows)


def exercise(w, q, root, cfg):
    end = int(time.time())*1000
    for i, tenant in enumerate(("101", "202"), 1):
        telemetry(w, end, tenant, i)
        delta(w, tenant, 1, end-50, 10*i)
    original = verify(q, end, "101", 1)
    eventually(lambda: ready(q), 25)
    eventually(lambda: not values(q, "101", "temp[1s]", time=end/1000), 20)
    t = end-50
    # The old raw input must expire, but the continuation should stay visible
    # for the tier's 5m test horizon, including the forced RF3 restart.
    continuation = t + 300_000
    for tenant, n in [("101", 15), ("202", 85)]:
        assert write(w, tenant, [(continuation, n)])[0] == 204
    response = control(q, "101", "backup", 1)
    key = response["backup_id"]
    assert response["independent"] and response["tenant"] == "101"
    parts = sorted((root/"backup"/key).glob("*.zmt"))
    assert parts and {f.suffix for f in (root/"backup"/key).iterdir()} == {".zmt", ""}
    target = dict(cfg["tenants"][0], id="303", name="restored", storage_binding="alternate")
    token = tenancy.bearer("101", scope="export")
    restore(q, target, key, expected=401)
    restore(q, target, key, tenancy.bearer("101", scope="read"), 403)
    restore(q, target, key, tenancy.bearer("202", scope="export"), 403)
    damaged = parts[0].read_bytes()
    parts[0].write_bytes(damaged[:-1])
    restore(q, target, key, token, 503)
    assert request(q, "/api/v1/query?query=1", "303")[0] == 403
    parts[0].write_bytes(damaged)
    assert request(q, "/api/v1/admin/tenant/backup", "101", b"{}", scope="operate")[0] == 403
    print("separate source authorization and independent root integrity passed")
    sources = list((root/"bucket").glob("**/tenants/101"))
    for i, source in enumerate(sources):
        source.rename(root/f"detached-source-{i}")
    restore(q, target, key, token)
    assert request(q, "/api/v1/query?query=1", "303", epoch=1)[0] == 403
    assert list((root/"destination").glob("*/tenants/303/**/*.zmo"))
    restore(q, target, key, token, 403)
    assert original == verify(q, end, "303", 1, 2)
    delta(w, "303", 2, continuation, 4, start=t)
    check(q, end, original, continuation)
    events = get(q, "303", "status/tenant", 2)["audit"]
    assert any(e["source"] == "101" and e["result"] == "verified" for e in events)
    print("new binding, ID, exact statistics, metadata and Delta prefix continuation passed")
    return end, original, continuation


def cold_restore(binary, root, store):
    archive = root / "independent"
    config = settings(store, keep="2h", raw_keep="1h")
    for item in config["tenants"]:
        item["policy"]["raw_storage"] = dict(type="object", evict_after="7s")
    with Cluster(binary,root/"prod",shards=2,slots=4,mode="all") as c:
        c.cfg.update(config)
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        end = int(time.time())*1000
        for i,tenant in enumerate(["101","202"],1):
            telemetry(w, end, tenant, i)
            delta(w, tenant, 1, end-50, 10*i)
        def archived(tenant):
            shards = get(q, tenant, "status/archive")["shards"]
            replicas = [row for slot in shards for row in slot["replicas"]]
            return (replicas and all(not row["raw"]["localBytes"] for row in replicas)
                    and any(row["raw"]["remoteOnly"] for row in replicas)
                    and ready(q,tenant))
        for tenant in ("101","202"):
            eventually(lambda: archived(tenant), 40)
        original = [verify(q, end, tenant, i) for i,tenant in enumerate(["101","202"],1)]
        result = json.loads(c.admin("backup", "--archive", archive).stdout)
        digest = result["sha256"]
        assert result["independent"] and result["tenants"] == 2
        assert json.loads(c.admin("verify", "--archive", archive, "--digest", digest).stdout)["verified"]
    if store["service"] == "fs":
        (root/"bucket").rename(root/"detached-source")
    else:
        # Destination and backup must be independent of the source S3 key.
        Path(store["credential_ref"]).unlink()
    config["object_stores"]["cold"] = dict(service="fs", root=str(root/"destination"))
    with Cluster(binary,root/"recovery",shards=4,slots=4,extra=1,mode="all",
                 cluster_id="recovered-cold") as c:
        for i, n in enumerate(c.cfg["storage"]):
            n.update(standby=False, zone=f"z{i}")
        c.cfg.update(config, restore_from=digest)
        c.config()
        for node in c.nodes:
            c.admin("restore", "--archive", archive, "--to", node, "--digest", digest)
        c.launch(restored=True)
        w, q = c.urls[c.inserts[1]], c.urls[c.selects[1]]
        def retained():
            for i,tenant in enumerate(["101","202"],1):
                assert original[i-1] == verify(q, end, tenant, i)
                assert get(q, tenant, "metadata")["zm_delta_total"][0]["help"] == "source "+tenant
                assert values(q,tenant,"sum(count_over_time(temp[1s]))", time=end/1000)[0]["value"][1] == "64"
        retained()
        del c.cfg["restore_from"]
        c.publish(c.candidate("release"))
        t = int(time.time()*1000)
        delta(w,"101",1,t,4,start=end-50)
        c.admin("checkpoint")
        for n in c.nodes:
            c.stop(n,kill=True)
        for n in c.nodes:
            c.start(n)
        c.wait()
        retained()
        assert values(q,"101","zm_delta_total",time=t/1000)[0]["value"][1] == "14"
        assert values(q,"202","zm_delta_total",time=t/1000)[0]["value"][1] == "20"
        c.admin("repair")
        c.admin("repair","--verify-only")
        print("cold raw and rollup backup, detached source, fresh four-node RF3 restore, Delta and checkpoint replay passed")


def run(args, root, store):
    cfg = settings(store)
    cfg["object_stores"]["alternate"] = dict(service="fs", root=str(root/"destination"))
    cfg["node_resources"]["backup_dir"] = str(root/"backup")
    if args.cluster:
        cold_restore(args.binary, root, store)
    else:
        cfg["checkpoint_interval"] = "100ms"
        with single(args.binary, root, **cfg) as (proc, q, _):
            data = exercise(q, q, root, cfg)
            proc.kill()
            proc.wait()
        with single(args.binary, root, **cfg) as (_, q, _):
            check(q, *data)
            print("restored tenant survived a standalone crash")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--cluster", action="store_true")
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    with contextlib.ExitStack() as stack:
        root = args.work_dir or Path(stack.enter_context(tempfile.TemporaryDirectory()))
        root.mkdir(exist_ok=True, parents=True)
        fs = dict(service="fs", root=str(root/"bucket"))
        run(args, root, stack.enter_context(minio(root)) if args.minio else fs)
