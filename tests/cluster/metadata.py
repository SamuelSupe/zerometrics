"""A missed family update is observable and independently repairable."""
import json
import time

from cluster import get, http, main, query
from shared_nothing import isolated
import otlp


def metadata(c):
    c.launch()
    a, b = c.inserts
    now = (int(time.time()) - 2) * 10**9
    name = "already_installed_total"
    original = otlp.delta(now-60*10**9, 4, name=name)
    assert otlp.push(c.urls[a], original) == 0
    # Each update reaches a different intersecting pair. The newest update of
    # one family must not erase another family's independently replicated key.
    with isolated(c, a, c.nodes[0]):
        assert otlp.push(c.urls[a], otlp.delta(now, 1, name="added_total")) == 0
    changed = otlp.delta(now, 6, name=name)
    changed.resource_metrics[0].scope_metrics[0].metrics[0].description = "new definition"
    with isolated(c, b, c.nodes[1]):
        assert otlp.push(c.urls[b], changed) == 0

    def check():
        for endpoint in c.selects:
            q = c.urls[endpoint]
            for node in c.nodes:
                with isolated(c, endpoint, node):
                    data = get(q, "metadata")
                    assert data[name][0]["help"] == "new definition" and "added_total" in data, data
                    assert query(q, name, now//10**9+1)[0]["value"][1] == "10"
            with isolated(c, endpoint, *c.nodes[:2]):
                assert http(q + "/api/v1/metadata")[0] == 503

    check()
    verify = c.admin("repair", "--verify-only", check=False)
    assert verify.returncode and "replica metadata diverged" in verify.stderr, verify
    progress = c.root/"progress.json"
    action = ["--tenant", "101", "--from-slot", 0, "--to-slot", c.cfg["virtual_slots"],
              "--jobs", 2, "--rate-mib", 4, "--progress", progress]
    report = json.loads(c.admin("repair", *action).stdout)
    assert report["verified"] == c.cfg["virtual_slots"], report
    assert json.loads(progress.read_bytes())["next"] == report["verified"]
    assert c.admin("repair", "--verify-only", *action, check=False).returncode
    c.admin("repair", "--verify-only")
    c.admin("checkpoint")
    for node in c.nodes:
        c.stop(node, kill=True)
        c.start(node)
    c.wait()
    c.admin("repair", "--verify-only")
    check()
    print("metadata quorum, verification without mutation, scoped repair, cursor binding and WAL restart passed")


if __name__ == "__main__":
    main(metadata)
