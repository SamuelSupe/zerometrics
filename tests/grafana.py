"""Fill an isolated demo DB, compare GET and POST, optionally import the dashboard into a local Grafana."""
import argparse
import json
import math
from pathlib import Path
import time
from urllib.parse import urlencode

from e2e import field, get, http, series, write


def fixture(base, end, headers):
    for i, service in enumerate(["billing", "checkout", "delivery"]):
        job = "worker" if i == 2 else "api"
        for j in range(2):
            labels = {"__name__": "requests_total", "job": job,
                      "instance": f"{job}-{i*2+j+1:02}", "service": service}
            count = 0
            points = []
            for t in range(end-86400-300, end+1, 15):
                count += round((4-i)*150 + 115*math.cos(t/4400+i) + 63*math.sin(t/611+j) + 21*((t//15)%6))
                points.append((1000*t, count))
            payload = series(labels, points)
            if i == j == 0:
                payload += field(3, b"\x08\x01"+field(2, "requests_total")+field(4, "Simulated completed requests"))
            status, _, body = write(base, payload, headers=headers, auth=False)
            assert status == 204, (status, body)


def compare(base, headers, path, **params):
    expected = get(base, path, headers=headers, auth=False, **params)
    status, _, response = http(base+"/api/v1/"+path, urlencode(params).encode(),
                               {**headers, "Content-Type": "application/x-www-form-urlencoded"}, auth=False)
    assert status == 200 and json.loads(response)["data"] == expected, (status, response[:150])
    return expected


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="http://127.0.0.1:8428")
    parser.add_argument("--grafana", help="isolated local Grafana with a datasource uid 'zerometrics'")
    parser.add_argument("--credentials-dir", type=Path, default=Path("run/local/auth"))
    parser.add_argument("--tenant", default="101")
    args = parser.parse_args()
    if not args.tenant.isascii() or not args.tenant.isdecimal() or args.tenant.startswith("0"):
        parser.error("use a canonical positive tenant ID")
    def headers(scope):
        token = (args.credentials_dir/f"{args.tenant}.{scope}.token").read_text().strip()
        return {"X-Scope-OrgID": args.tenant, "Authorization": "Bearer "+token}
    read = headers("read")
    end = int(time.time())//15*15
    assert not get(args.db, "label/__name__/values", headers=read, auth=False), "use a fresh 2d demo tenant"
    fixture(args.db, end, headers("write"))
    q = "sum by (service) (rate(requests_total[5m]))"
    instant = compare(args.db, read, "query", query=q, time=end)["result"]
    result = compare(args.db, read, "query_range", query=q, start=end-86400, end=end, step=60)["result"]
    assert len(instant) == len(result) == 3
    assert all(len(r["values"]) == 1441 for r in result)
    assert {r["metric"]["service"]: r["values"][-1] for r in result} == {
        r["metric"]["service"]: r["value"] for r in instant}
    match = {"match[]": 'requests_total{job="worker"}', "start": end-86400, "end": end}
    assert len(compare(args.db, read, "series", **match)) == 2
    assert compare(args.db, read, "labels", **match) == ["__name__", "instance", "job", "service"]
    assert compare(args.db, read, "label/instance/values", **match) == ["worker-05", "worker-06"]
    meta = get(args.db, "metadata", headers=read, auth=False, metric="requests_total")["requests_total"][0]
    assert meta["type"] == "counter" and meta["help"] == "Simulated completed requests", meta
    print("24h, 3 services x 1441 points, metadata, labels, GET and POST verified", instant)
    if args.grafana:
        dashboard = Path(__file__).resolve().parents[1]/"examples/grafana/requests.json"
        payload = json.dumps({"dashboard": json.loads(dashboard.read_text()), "overwrite": False})
        status, _, response = http(args.grafana+"/api/dashboards/db", payload.encode(),
                                   {"Content-Type": "application/json"}, auth=False)
        assert status == 200, (status, response[:200])
        print(args.grafana+json.loads(response)["url"])


if __name__ == "__main__":
    main()
