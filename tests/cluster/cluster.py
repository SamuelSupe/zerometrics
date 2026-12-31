"""Isolated process fixture. Run inside OrbStack Linux, never on the host."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
import tenancy  # noqa: E402
from e2e import get, http, port, query, reserve_listener, series, wait_ready, write  # noqa: E402

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ISSUER = Ed25519PrivateKey.generate()
PORTS = range(15000,31500)


def eventually(test, timeout=20):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            result = test()
            if result:
                return result
        except (AssertionError, OSError, KeyError, IndexError) as e:
            last = e
        time.sleep(0.075)
    raise AssertionError(f"{test} did not converge: {last}")


class Cluster:
    def __init__(self, binary, root, *, shards=8, copies=3, extra=0, clients=2,
                 policy=None, resources=None, query_limits=None, cluster_id=None, raw=False, mode="quorum", slots=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.runtime_env = {"TOKIO_WORKER_THREADS": "3", "GOMAXPROCS": "2"}
        self.binary = str(Path(binary).resolve())
        self.nodes = [f"store-{i}" for i in range(copies + extra)]
        assert copies == 3, "Shared Nothing requires RF3"
        self.stores = self.nodes[:copies]
        self.inserts = [f"insert-{i}" for i in range(clients)]
        self.selects = [f"select-{i}" for i in range(clients)]
        self.raw = raw
        self.port_leases = []
        self.reservations = {}
        self.processes = {}
        self.logs = {}
        self.urls = {name: f"http://127.0.0.1:{self.newport()}"
                     for name in self.nodes + self.inserts + self.selects}
        self.grpc = {name: f"127.0.0.1:{self.newport()}" for name in self.inserts}
        peers = self.inserts + self.selects + ["admin-0","repair-0","backup-0"]
        identity = self.root / "identity"
        subprocess.run(["bash", ROOT / "scripts/cluster-dev-certs.sh", identity, *self.nodes, *peers],
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=True)
        self.cfg = dict(cluster_id=cluster_id or f"test-cluster-{os.getpid()}", shard_count=shards,
                        write_mode=mode, virtual_slots=slots or min(shards*4,4096),
                        **tenancy.platform(self.root),
                        replication_factor=copies, placement=dict(distinct_hosts=True, distinct_zones=copies),
                        storage=[dict(id=name, zone=str(i % copies), address=f"127.0.0.{i+2}:{self.newport()}",
                                      data_dir=str(self.root / name), standby=i >= copies)
                                 for i, name in enumerate(self.nodes)],
                        ingest=dict(replicas=clients, http_addr="127.0.0.1:8428", grpc_addr="127.0.0.1:4317"),
                        query=dict(replicas=clients, http_addr="127.0.0.1:8429", require_complete=True,
                                   max_samples=50_000_000, query_memory_mib=256, query_max_series=1_000_000),
                        policy=dict(policy or {}), resources=dict(block_cache_mib=16, max_ingest_mib=64,
                                                          request_timeout_ms=4500),
                        transport=dict(mutual_tls=True, identity_dir=str(identity), clients=peers,
                            management={n: f"127.0.0.1:{self.newport()}" for n in self.inserts+self.selects}))
        if os.getenv("ZM_INDEXED_LOG") == "1":
            self.cfg["indexed_log"] = True
        if os.getenv("ZM_GROUPED_LOG") == "1":
            self.cfg["grouped_log"] = True
        self.cfg["resources"].update(resources or {})
        self.cfg["query"].update(query_limits or {})
        self.path = self.root / "deployment.yaml"
        self.secret = self.root / "signing.der"
        self.public = self.root / "deployment.pub"
        self.issuer = self.root / "issuer.pub"
        self.issuer.write_bytes(ISSUER.public_key().public_bytes_raw())
        self.cfg["auth"]["key_ref"] = str(self.issuer)
        self.admin("keygen", "--signing-key", self.secret, "--config-public-key", self.public)
        self.config()

    def configure_offline_owner(self):
        # The compatibility runners start only self.stores. The fourth
        # identity participates in placement, but its RPC port stays down.
        assert self.cfg["write_mode"] == "all" and len(self.nodes) == 4
        self.cfg["storage"][-1].update(standby=False, zone="fourth")
        self.config()

    def committed_handoffs(self):
        status = self.status(self.inserts[0])
        assert status["read_copies"] == 2 and status["write_copies"] == 3
        assert status["w3_single_failure_slots"] == self.cfg["virtual_slots"]
        assert len(status["members"]) == 3
        committed = 0
        for owner in self.stores:
            code, _, body = http(self.urls[owner]+"/metrics")
            assert code == 200
            committed += int(next(line.split()[1] for line in body.splitlines()
                                 if line.startswith(b"zerometrics_handoff_committed_total ")))
        return committed

    def spec(self):
        policy = self.cfg["policy"] = dict(self.cfg["policy"])
        settings = {k:policy.pop(k) for k in ("backfill_window","raw_retention","raw_storage","tiers") if k in policy}
        if settings:
            self.cfg["tenants"][0]["policy"] = settings
        values = dict(self.cfg)
        routing = dict(algorithm="rendezvous", virtual_slots=values.pop("virtual_slots"),
                       ranges=values.pop("shard_count"))
        if "previous" in values:
            routing["previous"] = values.pop("previous")
        cluster = dict(id=values.pop("cluster_id"), storage_nodes=values.pop("storage"), routing=routing)
        for k in ("write_mode","replication_factor","quota_strategy","burst_percent","instance_hosts",
                  "revoked_subjects","lease_seconds"):
            if k in values:
                cluster[k] = values.pop(k)
        return dict(cluster=cluster, **values)

    def sign(self, path, previous=None, check=True):
        source = path.with_suffix(".input")
        source.write_text(json.dumps(self.spec(), indent=2))
        cmd = [self.binary, "--role", "zm-admin", "--operation", "sign",
               "--config", str(source), "--signing-key", str(self.secret), "--output", str(path)]
        if previous:
            cmd.extend(["--previous-config", str(previous)])
        r = subprocess.run(cmd, capture_output=True, text=True)
        if check:
            assert r.returncode == 0, (r.stderr, r.stdout)
        return r

    def config(self, check=True):
        assert not self.processes
        self.path.unlink(missing_ok=True)
        return self.sign(self.path, check=check)

    def candidate(self, name="proposal"):
        path = self.root / (name + ".yaml")
        self.sign(path, self.path)
        return path

    def publish(self, candidate, check=True, timeout=90, flags=()):
        result = candidate.with_suffix(".active")
        r = self.admin("publish", "--signing-key", self.secret, "--next-config", candidate,
                       "--output", result, "--admin-timeout", f"{timeout-2}s", *flags, check=check, timeout=timeout)
        if r.returncode == 0:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_bytes(result.read_bytes())
            tmp.replace(self.path)
        return r

    def newport(self):
        p, lease, held = reserve_listener(PORTS)
        self.port_leases.append(lease)
        self.reservations[p] = held
        return p

    def external_address(self):
        p = self.newport()
        self.reservations.pop(p).close()
        return f"127.0.0.1:{p}"

    def command(self, name, *extra):
        role = "storage" if name in self.nodes else name.split("-")[0]
        return [self.binary, "--config", str(self.path), "--role", "zm-" + role, "--node-id", name, *extra]

    def start(self, name, *extra, env=None):
        assert name not in self.processes
        log = self.root / (name + ".log")
        self.logs[name] = log
        command = self.command(name, "--http-addr", self.urls[name][7:], *extra)
        if name in self.inserts:
            command += ["--grpc-addr", self.grpc[name]]
        if name in self.selects and self.raw:
            command.append("--no-batch-queries")
        endpoints = [self.urls[name]]
        if name in self.inserts:
            endpoints.append(self.grpc[name])
        if name in self.cfg["transport"]["management"]:
            endpoints.append(self.cfg["transport"]["management"][name])
        if name in self.nodes:
            endpoints.append(self.cfg["storage"][self.nodes.index(name)]["address"])
        for endpoint in endpoints:
            sock = self.reservations.pop(int(endpoint.rsplit(":", 1)[1]), None)
            if sock:
                sock.close()
        with log.open("ab") as out:
            self.processes[name] = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT, env={
                **os.environ, "RUST_BACKTRACE":"0", "ZM_TEST_LINKS":str(self.root/"links"),
                **self.runtime_env, **(env or {})})
        return self.processes[name]

    def stop(self, name, kill=False):
        p = self.processes.pop(name)
        if p.poll() is None:
            p.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        return p.returncode

    def shutdown(self):
        for sock in self.reservations.values():
            sock.close()
        for name in list(self.processes)[::-1]:
            self.stop(name)
        for lease in self.port_leases:
            lease.close()

    def ready(self, name, timeout=20):
        return wait_ready(self.processes[name], self.urls[name], timeout)

    def status(self, name=None):
        return get(self.urls[name or self.selects[0]], "status/cluster")

    def complete(self):
        return all(self.status(n)["complete"] for n in self.inserts + self.selects if n in self.processes)

    def wait(self):
        for name in self.processes:
            self.ready(name)
        eventually(self.complete)

    def wait_ingress(self, name):
        """Read a complete fixture only after RF3 apply, independent of the WAL timer."""
        if self.cfg["write_mode"] != "async":
            return 0
        def applied():
            status, _, body = http(self.urls[name]+"/metrics")
            assert status == 200
            m = {k: int(v) for k,v in (line.split() for line in body.decode().splitlines()
                                       if line.startswith("zerometrics_async_"))}
            if m["zerometrics_async_pending_requests"]:
                return None
            return m
        m = eventually(applied)
        assert not m["zerometrics_async_failed_requests_total"], m
        assert m["zerometrics_async_applied_samples_total"] == m["zerometrics_async_accepted_samples_total"], m
        return m["zerometrics_async_accepted_requests_total"]

    def wait_journals(self):
        """For an idle async fixture, verify application *and* every WAL prefix."""
        if self.cfg["write_mode"] != "async":
            return
        for name in self.inserts:
            self.wait_ingress(name)
        def synced():
            for name in self.nodes:
                code, _, body = http(self.urls[name]+"/metrics")
                assert code == 200
                counts = {k: int(v) for k,v in (line.split() for line in body.decode().splitlines()
                          if line.startswith("zerometrics_storage_wal_") and not "seconds" in line)}
                if (counts["zerometrics_storage_wal_pending_entries"] or
                        counts["zerometrics_storage_wal_pending_bytes"] or
                        counts["zerometrics_storage_wal_buffered_entries_total"] !=
                        counts["zerometrics_storage_wal_flushed_entries_total"]):
                    return False
            return True
        eventually(synced)

    def launch(self, restored=False, flags=()):
        for name in self.nodes:
            self.start(name, *([] if restored else ["--bootstrap"]), *flags)
        for name in self.inserts + self.selects:
            self.start(name, *flags)
        self.wait()

    def admin(self, op, *args, check=True, timeout=60):
        name = "backup-0" if op in ("backup","verify","restore") else "admin-0"
        result = subprocess.run(self.command(name, "--operation", op, *map(str, args)),
                                timeout=timeout, capture_output=True, text=True, env={**os.environ, "RUST_BACKTRACE": "0"})
        if check:
            assert result.returncode == 0, (op, args, result.stdout, result.stderr)
        return result

    def __enter__(self):
        self.auth = tenancy.issuer(ISSUER)
        self.auth.__enter__()
        return self

    def __exit__(self, kind, *args):
        if kind:
            for name, path in self.logs.items():
                print(name, path.read_text()[:750], path.read_text()[-1250:], file=sys.stderr)
        self.shutdown()
        self.auth.__exit__(kind, *args)


def smoke(c):
    c.launch()
    print("ready", c.status()["route"]["ring"]["version"])
    ts = int(time.time() - 70) * 1000
    w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
    payload = b"".join(series({"__name__": "replicated_total", "host": str(i), "job": str(i % 4)},
                              [(ts + 1000*j, float(i+j)) for j in range(61)]) for i in range(40))
    for name in c.inserts:
        result = write(c.urls[name], payload)
        assert result[0] == 204, result
    for name in c.selects:
        base = c.urls[name]
        data = query(base, "sum(replicated_total)", ts/1000+60)
        assert data[0]["value"][1] == "3180", data
        result = query(base, "sum(rate(replicated_total[30s]))", ts/1000+60)
        assert result[0]["value"][1] == "40", result
        assert len(get(base, "series", **{"match[]": "replicated_total"})) == 40
        assert len(get(base, "label/host/values")) == 40
    print("Remote Write retry, global sum/rate, series and label reads passed")
    c.admin("checkpoint")
    for name in c.stores:
        c.stop(name, kill=True)
    for name in c.stores:
        c.start(name)
    c.wait()
    eventually(lambda: query(q, "sum(replicated_total)", ts/1000+60)[0]["value"][1] == "3180")
    assert write(w, payload)[0] == 204
    print("local checkpoints and simultaneous crash recovery passed")


def main(test=smoke, *, extra=0):
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--work-dir", type=Path)
    ap.add_argument("--shards", type=int, default=8)
    ap.add_argument("--extra", type=int, default=extra)
    args = ap.parse_args()
    with contextlib.ExitStack() as stack:
        root = args.work_dir or stack.enter_context(tempfile.TemporaryDirectory())
        with Cluster(args.binary, root, shards=args.shards, extra=args.extra) as c:
            test(c)


if __name__ == "__main__":
    main()
