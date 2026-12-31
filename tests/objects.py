"""Functional archive checks against OpenDAL FS and an isolated MinIO bucket."""
import argparse
import contextlib
import json
import hashlib
import os
from pathlib import Path
import secrets
import shutil
import struct
import subprocess
import tempfile
import time
from urllib.parse import urlencode

from e2e import KERNEL_ARCH
from multi import Cluster, control, eventually, get, otlp, port, raw, request, series, single, values

IDS = ("101", "202")
# A typical resource attribute makes the canonical key eligible for the full-key
# comparison leaf. Keep it in the expected labels, including after eviction.
SOURCE = "https://telemetry.example.invalid/regions/west/telemetry/api/query/checks"


@contextlib.contextmanager
def minio(root):
    with minio_server(root) as (store, _, _):
        yield store


@contextlib.contextmanager
def minio_server(root):
    docker = ["sudo", "-n", "--preserve-env=MINIO_ROOT_USER,MINIO_ROOT_PASSWORD", "docker"] if os.getuid() else ["docker"]
    name = "zm-test-" + secrets.token_hex(6)
    address = "127.0.0.1:" + str(port())
    env = dict(os.environ, MINIO_ROOT_USER="zm" + secrets.token_hex(6),
               MINIO_ROOT_PASSWORD=secrets.token_urlsafe(24))
    image = os.environ.get("ZM_MINIO_IMAGE", "bitnamilegacy/minio:2025.7.23")
    subprocess.run([*docker, "run", "--rm", "-d", "--name", name, "-p", address + ":9000",
                    "-e", "MINIO_ROOT_USER", "-e", "MINIO_ROOT_PASSWORD",
                    "--entrypoint", "minio", image, "server", "/tmp/objects"],
                   check=True, env=env, stdout=subprocess.DEVNULL)
    try:
        def create():
            # An ephemeral URL-safe password can begin with a dash.
            script = ('mc --config-dir /tmp/mc alias set -- local http://127.0.0.1:9000 '
                      '"$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && '
                      'mc --config-dir /tmp/mc mb --ignore-existing local/zmarchive')
            return subprocess.run([*docker, "exec", name, "sh", "-ec", script],
                                  capture_output=True, timeout=8).returncode == 0
        eventually(create)
        creds = root/"credentials.json"
        creds.write_text(json.dumps(dict(access_key_id=env["MINIO_ROOT_USER"],
                                         secret_access_key=env["MINIO_ROOT_PASSWORD"])))
        creds.chmod(0o600)
        yield dict(service="s3", root="cold", bucket="zmarchive", region="us-east-1",
                   endpoint="http://" + address, credential_ref=str(creds)), docker, name
    finally:
        subprocess.run([*docker, "rm", "-f", name], check=True, stdout=subprocess.DEVNULL)


def policy(age="7s", keep="5m", backfill="5s", raw_keep="8s"):
    return dict(backfill_window=backfill, raw_retention=raw_keep, tiers=[
        dict(name="short", interval="1s", retention=keep, storage=dict(type="object", evict_after=age),
             rules=[dict(metric="temp", kind="gauge", group_by=["zone"],
                         stats=["sum", "min", "max", "first", "last", "count", "first_time", "last_time"]),
                    dict(metric="events_total", kind="counter", group_by=[], stats=["increase", "resets"]),
                    dict(metric="zm_latency", kind="histogram", group_by=[], stats=["histogram"])])])


def settings(store, ids=IDS, **options):
    return dict(object_stores={"cold": store},
                tenants=[dict(id=i, name="org"+i, storage_binding="cold", policy=policy(**options)) for i in ids],
                node_resources=dict(index_cache_mib=8, disk_cache_gib=1, archive_max_wait="0s",
                                    archive_block_kib=1, gc_grace="1s", deletion_grace="1s"))


def telemetry(w, end, tenant, factor, epoch=1):
    start, mid, last = end-900, end-400, end-100
    data = b"".join(
        series({"__name__": "temp", "instance": str(i), "zone": str(i % 2)},
               [(start, (i+1)*factor), (last, (i+2)*factor)]) +
        series({"__name__": "events_total", "instance": str(i)},
               [(start, 100*factor), (mid, factor), (last, 8*factor)]) for i in range(32))
    status = raw(w, tenant, data, epoch)
    assert status[0] == 204, status
    hist = otlp.exponential(last*10**6, 2)
    points = hist.resource_metrics[0].scope_metrics[0].metrics[0].exponential_histogram.data_points
    for _ in range(4*factor-1):
        points.add().CopyFrom(points[0])
    for i, point in enumerate(points):
        point.start_time_unix_nano = start*10**6
        point.attributes.add(key="instance").value.int_value = i
    code, _, body = request(w, "/v1/metrics", tenant, hist.SerializeToString(), epoch,
                            **{"Content-Type": "application/x-protobuf"})
    assert code == 200 and not body, (code, body)
    return data


def verify(q, end, tenant, factor, epoch=1):
    def val(expr):
        rows = values(q, tenant, expr, epoch, time=end/1000)
        return {r["metric"].get("zone"): float(r["value"][1]) for r in rows}
    assert val("temp:zm:short:count") == {"0": 32, "1": 32}
    assert val("temp:zm:short:sum") == {"0": 528*factor, "1": 560*factor}
    assert val("temp:zm:short:first") == {"0": factor, "1": 2*factor}
    assert val("temp:zm:short:last") == {"0": 2*factor, "1": 3*factor}
    assert val("temp:zm:short:last_time") == {"0": (end-100)/1000, "1": (end-100)/1000}
    assert val("events_total:zm:short:resets") == {None: 32}
    assert val("events_total:zm:short:increase") == {None: 256*factor}
    assert val("histogram_count(zm_latency:zm:short:histogram)") == {None: 8*factor}
    assert val("histogram_sum(zm_latency:zm:short:histogram)") == {None: 12*factor}
    assert not val('temp:zm:short:sum{instance!=""}')
    labels = get(q, tenant, "label/zone/values", epoch, **{"match[]": "temp:zm:short:sum",
                                                          "start": (end-1000)/1000, "end": end/1000})
    assert sorted(labels) == ["0", "1"], labels
    return get(q, tenant, "query_range", epoch, query='{__name__=~".*:zm:short:.*"}',
               start=(end-1000)/1000, end=end/1000, step=1)["result"]


def status(q, tenant="101", epoch=1):
    return get(q, tenant, "status/archive", epoch)


def ready(q, tenant="101", epoch=1, *, min_shards=1):
    state = status(q, tenant, epoch)
    shards = state.get("shards", [state])
    return sum(bool(s.get("objects")) for s in shards) >= min_shards and all(
        not t["localBytes"] and t["windows"] == t["published"]
        for s in shards for t in s.get("tiers", []))


def read_status(q, tenant, end, epoch=1):
    params = urlencode(dict(query="temp:zm:short:count", time=end/1000))
    return request(q, "/api/v1/query?"+params, tenant, epoch=epoch)


def compare_columns(q, end):
    # Key by label, then compare IEEE values, including -0, by their bits.
    rows = values(q, "101", "wide:zm:short:last", time=end/1000)
    assert all(r["metric"] == {"__name__": "wide:zm:short:last", "source": SOURCE,
                               "id": r["metric"]["id"]} for r in rows)
    return {r["metric"]["id"]: (r["value"][0], struct.pack(">d", float(r["value"][1]))) for r in rows}


def reset_inputs(q, end, tenant):
    # The second tenant has one dip inside an otherwise increasing counter.
    # Its histogram count still rises, but one interior bucket moves backwards.
    reset = tenant == "202"
    points = [(end-950+i*40, 4096+(i % 10)*2 if reset else 4096+i) for i in range(20)]
    assert raw(q, tenant, series({"__name__": "grid_total"}, points))[0] == 204
    req = otlp.exponential((end-800)*10**6, 34)
    metric = req.resource_metrics[0].scope_metrics[0].metrics[0]
    metric.name = "grid_latency"
    hist = metric.exponential_histogram
    hist.aggregation_temporality = 2  # Cumulative
    first = hist.data_points[0]
    first.start_time_unix_nano = (end-980)*10**6
    first.positive.bucket_counts[:] = [2]*17
    last = hist.data_points.add()
    last.CopyFrom(first)
    last.time_unix_nano = (end-150)*10**6
    last.positive.bucket_counts[:] = [3]*17
    if reset:
        last.positive.bucket_counts[15] = 1
    last.count = sum(last.positive.bucket_counts)
    last.sum = 1.5*last.count
    code, _, body = request(q, "/v1/metrics", tenant, req.SerializeToString(),
                            **{"Content-Type": "application/x-protobuf"})
    assert code == 200 and not body, (code, body)


def check_resets(q, end, tenant):
    def number(expr):
        result = values(q, tenant, expr, time=end/1000)
        assert len(result) == 1, (expr, result)
        return float(result[0]["value"][1])
    # A counter reset contributes its new value. A histogram reset adds
    # both complete observations, including the first known start time.
    expected = (19, 0, 51) if tenant == "101" else (18+4096+18, 1, 34+49)
    observed = (number("grid_total:zm:short:increase"), number("grid_total:zm:short:resets"),
                number("histogram_count(grid_latency:zm:short:histogram)"))
    assert observed == expected, (tenant, observed, expected)
    assert number("histogram_sum(grid_latency:zm:short:histogram)") == 1.5*expected[2]


def kernel_calls(q):
    code, _, metrics = request(q, "/metrics", "101", scope="platform")
    assert code == 200
    return {row.split('"')[1]: int(row.split()[-1]) for row in metrics.decode().splitlines()
            if row.startswith('zerometrics_zerolang_calls_total{')}


def run_local(binary, root, store):
    cfg = settings(store)
    cfg["checkpoint_interval"] = "100ms"
    cfg["tenants"][0]["policy"]["tiers"][0]["rules"].append(
        dict(metric="wide", kind="gauge", stats=["last"]))
    for tenant in cfg["tenants"]:
        tenant["policy"]["tiers"][0]["rules"].extend([
            dict(metric="grid_total", kind="counter", stats=["increase", "resets"]),
            dict(metric="grid_latency", kind="histogram", stats=["histogram"])])
    fixture = [0.0, -0.0, float("-inf"), float("inf"), 5e-324, -1.7976931348623157e308]
    fixture.extend((i-60)/17 for i in range(125))
    expected = {}
    with single(binary, root, **cfg) as (proc, q, _):
        end = int(time.time())*1000
        wide = b"".join(series({"__name__": "wide", "id": str(i), "source": SOURCE}, [(end-100, value)])
                        for i, value in enumerate(fixture))
        assert raw(q, "101", wide)[0] == 204
        projected = {str(i): (end/1000, struct.pack(">d", v)) for i, v in enumerate(fixture)}
        assert compare_columns(q, end) == projected
        for f, tenant in enumerate(IDS, 1):
            telemetry(q, end, tenant, f)
            reset_inputs(q, end, tenant)
            check_resets(q, end, tenant)
            expected[tenant] = verify(q, end, tenant, f)
        for f, tenant in enumerate(IDS, 1):
            try:
                eventually(lambda: ready(q, tenant), 18)
            except AssertionError:
                print(status(q, tenant))
                raise
            assert expected[tenant] == verify(q, end, tenant, f)
            check_resets(q, end, tenant)
            stats = status(q, tenant)
            assert stats["cacheHits"] and stats["requests"] and stats["capabilities"]["ready"], stats
            assert stats["remoteBytes"] > 0 and not stats["failures"], stats
            eventually(lambda: not values(q, tenant, "temp[1s]", time=end/1000))
        calls = kernel_calls(q)
        if calls and KERNEL_ARCH in ("aarch64", "x86_64"):
            required = {k: calls[k] for k in ("value_inversions", "bucket_check")}
            assert all(required.values()), required
            print("rollup calls", required)
        assert status(q, "101")["objects"] != status(q, "202")["objects"]
        assert request(q, "/api/v1/status/archive", "101", scope="read")[0] == 403
        print(store["service"], "two isolated gauge, reset, histogram and raw-expiry checks passed")
        proc.kill()
        proc.wait()
    shutil.rmtree(root/"node/object-cache-v3")
    cfg["node_resources"].update(index_cache_mib=0, disk_cache_gib=0)
    reads = []
    for native, cap in [(True, 4096), (False, 4096), (False, 0)]:
        cfg.update(zerolang=native, batch_queries=native, query_result_cache=False)
        cfg["node_resources"]["archive_range_kib"] = cap
        with single(binary, root, **cfg) as (_, q, _):
            before = status(q)["requests"]
            calls = kernel_calls(q).get("keydiff")
            assert compare_columns(q, end) == projected
            reads.append(status(q)["requests"] - before)
            if calls is not None and KERNEL_ARCH in ("aarch64", "x86_64"):
                delta = kernel_calls(q)["keydiff"] - calls
                assert delta >= len(projected) if native else delta == 0, (native, delta)
                if native:
                    print("native cold key comparisons", delta)
    assert 0 < reads[0] == reads[1] < reads[2], reads
    print("131 IEEE values match on local and cold reads, native/portable/unmerged request counts", reads)
    cfg["node_resources"]["archive_range_kib"] = 4096
    with single(binary, root, **cfg) as (_, q, _):
        for f, tenant in enumerate(IDS, 1):
            assert expected[tenant] == verify(q, end, tenant, f)
            check_resets(q, end, tenant)
        if store["service"] == "fs":
            obj, = (Path(store["root"])/"test-standalone/tenants/101").rglob("*.zmo")
            data = obj.read_bytes()
            # The first block holds "wide". A selector that only needs "temp"
            # must not fetch it, while a query requiring both must fail closed.
            first = 12 + int.from_bytes(data[8:12], "little")
            damaged = data[:first]+bytes([data[first] ^ 1])+data[first+1:]
            for corrupt in (None, data[:-7], data[:-1]+bytes([data[-1] ^ 1]), damaged):
                if corrupt is None:
                    obj.unlink()
                else:
                    obj.write_bytes(corrupt)
                params = urlencode(dict(query='{__name__=~".*:zm:short:.*"}', time=end/1000))
                result = request(q, "/api/v1/query?"+params, "101")
                assert result[0] == 503, (len(corrupt or b""), result)
                if corrupt is damaged:
                    assert read_status(q, "101", end)[0] == 200
                assert read_status(q, "202", end)[0] == 200
                obj.write_bytes(data)
            assert expected["101"] == verify(q, end, "101", 1)
            print("missing, truncated, corrupt footer and corrupt block produce 503 without affecting neighbor")
        else:
            cred = Path(store["credential_ref"])
            saved = cred.read_bytes()
            cred.write_bytes(b"{}")
            assert read_status(q, "101", end)[0] == 503
            cred.write_bytes(saved)
            assert read_status(q, "101", end)[0] == 200
        control(q, "101", "update", 1, tenant=dict(cfg["tenants"][0], quotas={"cold_read_requests": 1}))
        assert read_status(q, "101", end, 2)[0] == 429
        assert read_status(q, "202", end)[0] == 200
        control(q, "101", "freeze", 2)
        assert read_status(q, "101", end, 2)[0] == 403
        assert read_status(q, "101", end, 3)[0] == 403
        print("cold restart, operator refresh, query quota and revocation passed")


def run_cluster(binary, root, store):
    with Cluster(binary, root, shards=4, slots=4, extra=1) as c:
        cfg = settings(store)
        cfg["tenants"][0]["quotas"] = {"cold_read_requests": 512, "cold_read_mib_per_second": 16}
        c.cfg.update(cfg)
        c.config()
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        end = int(time.time())*1000
        expected = {}
        for f, tenant in enumerate(IDS, 1):
            telemetry(w, end, tenant, f)
            expected[tenant] = verify(q, end, tenant, f)
        for f, tenant in enumerate(IDS, 1):
            try:
                # This fixture writes to every shard. Seals are staggered and a
                # shard with no windows yet also reports zero local bytes.
                eventually(lambda: ready(q, tenant, min_shards=c.cfg["shard_count"]), 30)
            except AssertionError:
                print(status(q, tenant))
                raise
            assert expected[tenant] == verify(q, end, tenant, f)
            eventually(lambda: not values(q, tenant, "temp[1s]", time=end/1000))
        print("RF3 committed manifest, stable cross-shard cold reductions and histogram checks passed")
        c.stop(c.stores[0],kill=True)
        for f, tenant in enumerate(IDS, 1):
            assert expected[tenant] == verify(c.urls[c.selects[1]], end, tenant, f)
        c.start(c.stores[0])
        c.ready(c.stores[0])
        c.admin("checkpoint")
        for n in c.stores:
            c.stop(n, kill=True)
            shutil.rmtree(c.root/n/"object-cache-v3", ignore_errors=True)
        for n in c.stores:
            c.start(n)
        c.wait()
        for f, tenant in enumerate(IDS, 1):
            assert expected[tenant] == verify(q, end, tenant, f)
        print("RF3 degraded reads and recovery with empty SSD caches passed")
        # Replace the full AZ through a signed dual-write transition.
        c.cfg["previous"] = {name:100 for name in c.stores}
        c.cfg["storage"][0]["standby"] = True
        c.cfg["storage"][-1]["standby"] = False
        c.publish(c.candidate("drain"))
        c.admin("repair", "--jobs", "2")
        del c.cfg["previous"]
        c.publish(c.candidate("switch"))
        c.stop("store-0",kill=True)
        if store["service"]=="fs":
            for tenant in IDS:
                prefix=Path(store["root"])/c.cfg["cluster_id"]/"nodes/store-3/tenants"/tenant
                eventually(lambda:list(prefix.rglob("*.zmo")))
        c.start("store-0")
        c.ready("store-0")
        eventually(lambda:ready(q,min_shards=4),30)
        for f, tenant in enumerate(IDS, 1):
            assert expected[tenant] == verify(q, end, tenant, f)
        use=get(q,"101","status/usage")
        assert use["ledger"]["chargedColdBytesTotal"]>0 and len(use["shards"])==4,use
        assert sum(s["remoteBytes"] for s in use["shards"])>0,use
        print("independent archives after historical drain, metered cold reads on new owner passed")
        if store["service"] == "fs":
            full_backup(c, root, expected, end)
        c.cfg["tenants"][0].update(auth_epoch=2, quota_version=2, quotas=dict(cold_read_requests=1))
        c.publish(c.candidate("update"))
        rejected=read_status(q,"101",end,2)
        assert rejected[0]==429, rejected
        use=get(q,"101","status/usage",2)
        assert use["ledger"]["rejected"]["cold_read_requests"]>0,use
        assert read_status(q,"202",end)[0]==200


def full_backup(c, root, expected, end):
    volume = root/"export"
    c.admin("backup","--archive",volume)
    digest = hashlib.sha256((volume/"backup.json").read_bytes()).hexdigest()
    directory = root/"bucket"
    directory.rename(root/"offline")
    try:
        with Cluster(c.binary, root/"recovery", shards=2, slots=4, cluster_id="disaster") as dest:
            dest.cfg.update(settings(dict(service="fs",root=str(root/"secondary"),version=2)))
            dest.cfg["restore_from"]=digest
            dest.config()
            obj = next(volume.glob("*.zmt"))
            valid=obj.read_bytes()
            obj.write_bytes(valid[:-1])
            assert dest.admin("restore","--archive",volume,"--to",dest.stores[0],"--digest",digest,check=False).returncode
            obj.write_bytes(valid)
            for n in dest.stores:
                dest.admin("restore","--archive",volume,"--to",n,"--digest",digest)
            dest.launch(restored=True)
            for f, tenant in enumerate(IDS,1):
                assert expected[tenant] == verify(dest.urls[dest.selects[0]],end,tenant,f)
            for n in dest.stores:
                eventually(lambda:list((root/"secondary/disaster/nodes"/n).rglob("*.zmo")),25)
            dest.admin("preflight")
        print("independent backup rejected corruption and restored cold objects into a fresh cluster and binding")
    finally:
        shutil.rmtree(directory,ignore_errors=True)
        (root/"offline").rename(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fs = dict(service="fs", root=str(root/"bucket"))
        with minio(root) if args.minio else contextlib.nullcontext(fs) as store:
            (run_cluster if args.cluster else run_local)(args.binary, root, store)
