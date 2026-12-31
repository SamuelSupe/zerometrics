"""Exercise UTC activation, immutable bindings and online retention revisions."""
import argparse
import copy
from pathlib import Path
import subprocess
import tempfile
import time

from multi import Cluster, control, eventually, get, raw, series, single, tenancy, values
from objects import policy, ready, settings, telemetry, verify


def tiers(w, q, broken):
    control(q, "202", "create", 0, 429, tenant=dict(id="202", name="second"))
    next_spec = dict(id="101", name="first", storage_binding="unavailable", policy=policy())
    control(q, "101", "update", 1, 503, tenant=next_spec)
    assert get(q, "101", "status/tenant")["record"]["auth_epoch"] == 1
    assert values(q, "101", "1")[1] == "1"
    broken.unlink()
    end = (int(time.time()) - 1) * 1000
    boundary = end - 2000
    data = series({"__name__": "timeline", "source": "one"},
                  [(boundary-999, 4), (boundary, 10), (boundary+101, 3), (end-500, 20)])
    assert raw(w, "101", data)[0] == 204
    rule = dict(metric="timeline", kind="gauge", group_by=[], stats=["sum", "count"])
    minute = dict(name="new", interval="1s", retention="30m", rules=[rule])
    spec = dict(id="101", name="first", policy=dict(tiers=[minute]))
    control(q, "101", "update", 1, 400, tenant=spec, effective_at_ms=boundary+1)
    record = control(q, "101", "update", 1, tenant=spec, effective_at_ms=boundary)
    assert record["policy_version"] == 2 and record["tier_since"] == {"new": boundary}, record
    expected = [[(boundary+1000)/1000, "13"], [end/1000, "20"]]

    def check(epoch,q=q):
        rows = values(q, "101", "timeline:zm:new:sum[30s]", epoch, time=end/1000)
        assert len(rows) == 1 and rows[0]["values"] == expected, rows
        assert len(values(q, "101", "timeline[30s]", epoch, time=end/1000)[0]["values"]) == 4
        return True

    check(2)
    changed = copy.deepcopy(spec)
    changed["policy"]["tiers"][0]["rules"][0]["group_by"] = ["source"]
    control(q, "101", "update", 2, 400, tenant=changed)
    control(q, "101", "update", 2, 400, tenant=dict(spec, storage_binding="missing"))
    control(q, "101", "update", 2, 400, tenant=dict(spec, storage_binding="foreign"))
    control(q, "101", "update", 2, 400, tenant=dict(spec, storage_binding_version=1))
    extra = [dict(minute, name="three", interval="3s"), dict(minute, name="two", interval="2s")]
    spec["policy"]["tiers"].extend(extra)
    eventually(lambda: int(time.time())//6*6000 >= boundary)
    record = control(q, "101", "update", 2, tenant=spec)
    assert record["tier_since"]["two"] == record["tier_since"]["three"] == record["effective_at"]
    assert record["effective_at"] % 6000 == 0
    record = control(q, "101", "update", 3, tenant=dict(spec, quotas=dict(registered_series=30)))
    assert record["tier_since"]["new"] == boundary and record["policy_version"] == 3
    assert record["quota_version"] == 2
    check(4)
    print("UTC first eligible window, immutable grouping, rejected foreign binding and quota-only revision passed")
    return check


def move(binary, root):
    old = dict(service="fs", root=str(root/"first"), version=1)
    cfg = settings(old, ids=("101",))
    cfg["checkpoint_interval"]="100ms"
    cfg["object_stores"]["overlap"] = dict(service="fs", root=str(root/"first/test-standalone/tenants/101"))
    rejected = subprocess.run([binary, "--config", tenancy.local(root, **cfg), "--check-config"],
                              capture_output=True, timeout=6)
    assert rejected.returncode != 0 and b"nested tenant" in rejected.stderr + rejected.stdout
    del cfg["object_stores"]["overlap"]
    with single(binary, root, **cfg) as (_, q, _):
        end = int(time.time()) * 1000
        telemetry(q, end, "101", 1)
        eventually(lambda: ready(q), 25)
        expected = verify(q, end, "101", 1)
    path = root/"first"
    assert list(path.rglob("*.zmo"))
    relocated = dict(old, root=str(root/"changed"))
    cfg["object_stores"]["cold"] = relocated
    bad = subprocess.run([binary, "--config", tenancy.local(root, **cfg), "--data-dir", root/"node",
                          "--http-addr", "127.0.0.1:0", "--grpc-addr", "127.0.0.1:0"],
                         capture_output=True, timeout=6)
    assert bad.returncode != 0 and b"relocated binding" in bad.stderr + bad.stdout, bad
    cfg["object_stores"]["cold"] = dict(relocated, version=2, previous=[old])
    with single(binary, root, **cfg) as (_, q, _):
        assert verify(q, end, "101", 1) == expected
        spec = cfg["tenants"][0]
        control(q, "101", "update", 1, 400, tenant=dict(spec, storage_binding_version=3))
        record = control(q, "101", "update", 1, tenant=spec)
        assert record["binding_version"] == 2 and record["policy_version"] == 2
        assert verify(q, end, "101", 1, 2) == expected
        def published():
            state = get(q, "101", "status/archive", 2)
            return state["objects"] and all(obj["bindingVersion"] == 2 for obj in state["objects"])
        eventually(published)
        assert list((root/"changed").rglob("*.zmo"))
        eventually(lambda: not list(path.rglob("*.zmo")))
    with single(binary, root, **cfg) as (_, q, _):
        assert verify(q, end, "101", 1, 2) == expected
        # A wider admission window cannot unseal historical data.
        spec = copy.deepcopy(cfg["tenants"][0])
        spec["policy"].update(backfill_window="2m", raw_retention="5m")
        spec["policy"]["tiers"][0]["storage"]["evict_after"] = "2m"
        control(q, "101", "update", 2, tenant=spec)
        late = series({"__name__": "temp", "zone": "0"}, [(end-1, 999)])
        assert raw(q, "101", late, 3)[0] == 400
        assert verify(q, end, "101", 1, 3) == expected
    print("endpoint drift rejected, old binding read, verified copy, pointer switch and source cleanup passed")


def bindings(root):
    broken = root/"not-a-directory"
    broken.write_bytes(b"unavailable")
    return dict(foreign=dict(service="fs", root=str(root/"other"), allowed_tenants=["202"]),
                unavailable=dict(service="fs", root=str(broken/"cold"))), broken


def signed_tiers(c, broken):
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    spec = c.cfg["tenants"][0]
    original = spec.copy()
    spec.update(storage_binding="unavailable", policy=policy(), auth_epoch=2, policy_version=2)
    assert c.publish(c.candidate("unavailable"), check=False).returncode
    assert not list(c.root.glob(".zm-state-*/pending.json"))
    assert get(q, "101", "status/tenant")["record"]["auth_epoch"] == 1
    assert values(q, "101", "1")[1] == "1"
    broken.unlink()
    spec.clear()
    spec.update(original)
    rule = dict(metric="timeline", kind="gauge", group_by=[], stats=["sum", "count"])
    tier = dict(name="new", interval="1s", retention="30m", rules=[rule])
    spec.update(auth_epoch=2, policy_version=2, policy=dict(tiers=[tier]))
    c.publish(c.candidate("first-tier"))
    record = get(q, "101", "status/tenant", 2)["record"]
    boundary = record["tier_since"]["new"]
    assert boundary % 1000 == 0 and record["policy_version"] == 2
    end = boundary + 2000
    eventually(lambda: int(time.time()*1000) >= end)
    data = series({"__name__": "timeline", "source":"one"},
                  [(boundary-999,4), (boundary,10), (boundary+101,3), (end-500,20)])
    result = raw(w, "101", data, 2)
    assert result[0] == 204, result

    def check(epoch):
        rows = values(q, "101", "timeline:zm:new:sum[30s]", epoch, time=end/1000)
        assert len(rows) == 1 and rows[0]["values"] == [[boundary/1000+1, "13"], [end/1000, "20"]], rows
        assert len(values(q, "101", "timeline[30s]", epoch, time=end/1000)[0]["values"]) == 4

    check(2)
    spec.update(auth_epoch=3, policy_version=3)
    rule["group_by"] = ["source"]
    assert c.sign(c.root/"regroup.yaml", c.path, check=False).returncode
    rule["group_by"] = []
    for name in ["missing", "foreign"]:
        spec["storage_binding"] = name
        assert c.sign(c.root/(name+".yaml"), c.path, check=False).returncode
    spec.pop("storage_binding")
    spec["policy"]["tiers"].extend([dict(tier, name="three", interval="3s"),
                                     dict(tier, name="two", interval="2s")])
    eventually(lambda: int(time.time())//6*6000 >= boundary)
    c.publish(c.candidate("extra-tiers"))
    record = get(q, "101", "status/tenant", 3)["record"]
    assert record["tier_since"]["two"] == record["tier_since"]["three"] == record["effective_at"]
    assert record["effective_at"] % 6000 == 0
    spec.update(auth_epoch=4, quota_version=2, quotas=dict(registered_series=30))
    c.publish(c.candidate("quota"))
    record = get(q, "101", "status/tenant", 4)["record"]
    assert record["tier_since"]["new"] == boundary and record["policy_version"] == 3
    assert record["quota_version"] == 2
    check(4)
    print("signed binding preflight, UTC rollup boundaries, immutable grouping and quota revision passed")
    return check


def run(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        stores, broken = bindings(root)
        cfg = dict(node_resources=dict(max_open_tenants=1), object_stores=stores)
        with single(binary, root, **cfg) as (_, q, _):
            check = tiers(q, q, broken)
        with single(binary, root, **cfg) as (_, q, _):
            check(4,q)
    with tempfile.TemporaryDirectory() as tmp, Cluster(binary, tmp, shards=2) as c:
        c.cfg["node_resources"] = dict(max_open_tenants=1)
        c.cfg["object_stores"], broken = bindings(c.root)
        c.config()
        c.launch()
        check = signed_tiers(c, broken)
        c.admin("checkpoint")
        for node in c.stores:
            c.stop(node, kill=True)
        for node in c.stores:
            c.start(node)
        for node in c.stores:
            c.ready(node)
        eventually(lambda: all(get(c.urls[n], "101", "status/cluster", 4)["complete"] for n in c.selects))
        check(4)
    with tempfile.TemporaryDirectory() as tmp:
        move(binary, Path(tmp))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    run(parser.parse_args().binary)
