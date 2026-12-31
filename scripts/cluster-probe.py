"""Send one OTLP gauge through each local writer, check both query endpoints."""
import argparse
import json
from pathlib import Path
import struct
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def field(number, value):
    # The six fixed fields in this probe are all shorter than 128 bytes.
    if len(value) >= 128:
        raise ValueError("OTLP probe field too long")
    return bytes([number * 8 + 2, len(value)]) + value


def credentials(directory, tenant, scope):
    token = (directory/f"{tenant}.{scope}.token").read_text().strip()
    return {"Authorization": "Bearer "+token, "X-Scope-OrgID": tenant}


def send(port, metric, instant, value, headers):
    # ExportMetricsServiceRequest > ResourceMetrics > ScopeMetrics > Metric.
    point = b"\x19" + struct.pack("<Q", instant * 10**6) + b"\x31" + struct.pack("<q", value)
    gauge = field(1, metric.encode()) + field(5, field(1, point))
    msg = field(1, field(2, field(2, gauge)))
    req = Request(f"http://127.0.0.1:{port}/v1/metrics", msg, {**headers, "Content-Type":"application/x-protobuf"})
    with urlopen(req, timeout=15) as response:
        if response.status != 200 or response.read() not in (b"", b"\x0a\x00"):
            raise RuntimeError(f"OTLP write to {port} was not fully accepted")


def verify(directory, target, metric, at, value):
    params = urlencode({"query":metric, "time":at})
    url = f"http://127.0.0.1:{target}/api/v1/query?{params}"
    with urlopen(Request(url, headers=credentials(directory, "202", "read")), timeout=15) as response:
        if json.load(response)["data"]["result"]:
            raise RuntimeError("unexpected data for isolated tenant 202")
    with urlopen(Request(url, headers=credentials(directory, "101", "read")), timeout=15) as response:
        rows = json.load(response)["data"]["result"]
    if len(rows) != 1 or int(rows[0]["value"][1]) != value:
        raise RuntimeError((target, metric, value, rows))


def wait_applied(directory, port):
    base = f"http://127.0.0.1:{port}"
    headers = credentials(directory, "101", "platform")
    status = Request(base+"/api/v1/status/cluster", headers=headers)
    with urlopen(status, timeout=15) as response:
        if json.load(response)["data"]["write_mode"] != "async":
            raise RuntimeError("expected an asynchronous cluster")
    deadline = time.monotonic()+20
    while True:
        with urlopen(Request(base+"/metrics", headers=headers), timeout=5) as response:
            counts = {name: int(value) for name,value in (
                line.split() for line in response.read().decode().splitlines()
                if line.startswith("zerometrics_async_"))}
        if not counts["zerometrics_async_pending_requests"]:
            if (not counts["zerometrics_async_accepted_requests_total"] or
                    counts["zerometrics_async_failed_requests_total"] or
                    not counts["zerometrics_async_accepted_samples_total"] or
                    counts["zerometrics_async_accepted_samples_total"] != counts["zerometrics_async_applied_samples_total"]):
                raise RuntimeError(f"RF3 delivery incomplete at {port}: {counts}")
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out waiting for RF3 delivery at {port}")
        time.sleep(.05)


def wait_cold(directory, latest, cluster_id):
    url = "http://127.0.0.1:8429/api/v1/status/archive"
    req = Request(url, headers=credentials(directory, "101", "archive"))
    deadline = time.monotonic()+45
    while True:
        with urlopen(req, timeout=15) as response:
            shards = json.load(response)["data"]["shards"]
        ready = set()
        for shard in shards:
            for row in shard["replicas"]:
                if row["pendingUpload"] or not row["raw"]["remoteOnly"] or row["raw"]["localBytes"]:
                    continue
                for tier in row["tiers"]:
                    if (tier["name"] == "second" and not tier["localBytes"]
                            and tier["windows"] == tier["remoteOnly"]
                            and (tier["publishedThroughMs"] or 0) >= latest):
                        ready.add(row["node"])
        if len(ready) == 3:
            owners = ready
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"expected three independent evictions, got {sorted(ready)}")
        time.sleep(.25)
    root = directory.parent/"objects"/cluster_id/"nodes"
    for owner in owners:
        tenant = root/owner/"tenants"/"101"
        for pattern in ("shards/*/raw/**/*.zms", "**/*.zmo"):
            if not any(tenant.glob(pattern)):
                raise RuntimeError(f"missing {pattern} in {tenant}")
    print("Independent raw and rollup objects published and evicted on all three storage nodes")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", type=Path, default=Path("run/v05/cluster/auth"))
    parser.add_argument("--tiered", action="store_true")
    parser.add_argument("--async", dest="asynchronous", action="store_true")
    args = parser.parse_args()
    directory = args.dir
    probes = []
    for i, port in enumerate((8428, 8438)):
        ts = int(time.time() * 1000)
        metric = f"zm_cluster_probe_{i}"
        value = ts % 1_000_000 + i
        send(port, metric, ts, value, credentials(directory, "101", "write"))
        if args.asynchronous:
            wait_applied(directory, port)
        probes.append((metric, ts, value))
        for target in (8429, 8439):
            verify(directory, target, metric, ts/1000 + .01, value)
            print(f"OTLP {port} -> PromQL {target} verified {metric}={value}")
    if args.tiered:
        wait_cold(directory, max((stamp//1000+1)*1000 for _,stamp,_ in probes),
                  "metrics-async-05" if args.asynchronous else "metrics-tiered-05")
        for metric, stamp, value in probes:
            for target in (8429, 8439):
                verify(directory, target, metric, stamp/1000 + .01, value)
                verify(directory, target, metric+":zm:second:last", stamp//1000+1, value)
        print("Both query gateways read the cold samples and per-second rollups in tenant 101 only")


if __name__ == "__main__":
    main()
