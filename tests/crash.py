"""Kill a dedicated fault-injection build at storage boundaries. Run inside OrbStack."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import tempfile
import time

import tenancy
from e2e import http, port, query, series, wait_ready, write


class Instance:
    def __init__(self, binary, path):
        self.root = path
        addr = f"127.0.0.1:{port()}"
        self.base = "http://" + addr
        self.cmd = [binary, "--config", tenancy.local(path), "--http-addr", addr, "--grpc-addr", "127.0.0.1:0",
                    "--data-dir", str(path / "data")]
        self.stamp = int(time.time() - 30) * 1000
        self.ledger = []

    @contextlib.contextmanager
    def server(self, stage=""):
        with (self.root / "server.log").open("ab") as log:
            env = dict(os.environ, ZM_TEST_KILL_AT=stage, GOMAXPROCS="2", TOKIO_WORKER_THREADS="2")
            # Inherit Python's ignored SIGXFSZ to observe EFBIG as an I/O error.
            p = subprocess.Popen(self.cmd, env=env, restore_signals=False,
                                 stdout=log, stderr=subprocess.STDOUT)
            try:
                wait_ready(p, self.base)
                yield p
            finally:
                if p.poll() is None:
                    p.terminate()
                    p.wait(10)

    def payload(self, k):
        return series({"__name__": "crash_total", "job": "recovery"}, [(self.stamp + k * 1000, k + 1)])

    def record(self, k):
        status, _, body = write(self.base, self.payload(k))
        assert status == 204, (status, body)
        self.ledger.append(k)

    def checkpoint(self):
        return http(self.base + "/api/v1/admin/tsdb/checkpoint", b"")

    def verify(self, expected):
        result = query(self.base, "crash_total[2m]")
        values = result[0]["values"]
        want = [[self.stamp//1000 + k, str(k+1)] for k in expected]
        assert len(result) == 1 and values == want, (values, want)


def kill(binary, stage):
    with tempfile.TemporaryDirectory(prefix="zm-kill-") as tmp:
        db = Instance(binary, Path(tmp))
        with db.server():
            db.record(0)
        with db.server(stage) as proc:
            try:
                if stage.startswith("checkpoint"):
                    db.record(1)
                    db.checkpoint()
                elif stage.startswith("merge"):
                    for i in range(1, 7):
                        db.record(i)
                        assert db.checkpoint()[0] == 200
                elif stage == "after_ack":
                    db.record(1)
                    proc.kill()
                else:
                    write(db.base, db.payload(1))
            except (OSError, ConnectionError):
                pass  # lost response is the point of this scenario
            assert proc.wait(timeout=10) == -signal.SIGKILL, stage
        with db.server():
            if stage in ("wal_before_publish", "published_before_response"):
                db.verify([0, 1])
            else:
                db.verify(db.ledger)
            # The sender cannot distinguish an interrupted append from a lost
            # response. Replay once and check the complete ordered raw stream.
            db.record(1)
            db.verify(sorted(set(db.ledger)))
            assert db.checkpoint()[0] == 200
        with db.server():
            db.verify(sorted(set(db.ledger)))
        return {"stage": stage, "survived": len(set(db.ledger)), "retry": "exactly_once"}


def interrupted_dictionary(binary):
    with tempfile.TemporaryDirectory(prefix="zm-define-") as tmp:
        db = Instance(binary, Path(tmp))
        with db.server():
            db.record(0)
        new = series({"__name__": "newly_defined"}, [(db.stamp + 1000, 81)])
        with db.server("dictionary_before_sync") as proc:
            with contextlib.suppress(OSError, ConnectionError):
                write(db.base, new)
            assert proc.wait(timeout=10) == -signal.SIGKILL

        # A valid cached definition may be read during startup. Refuse
        # readiness if the journal containing it cannot be synchronized.
        env = dict(os.environ, ZM_TEST_FAIL_SERIES_SYNC="1")
        result = subprocess.run(db.cmd, timeout=10, env=env, capture_output=True)
        assert result.returncode > 0, result
        with db.server() as proc:
            db.verify([0])
            assert not query(db.base, "newly_defined")
            assert write(db.base, new)[0] == 204
            proc.kill()
            proc.wait(timeout=10)
        with db.server():
            db.verify([0])
            result = query(db.base, "newly_defined[2m]")
            assert len(result) == 1 and result[0]["values"] == [[db.stamp//1000 + 1, "81"]]
        return {"stage":"dictionary_before_sync", "sync_error":"startup blocked", "retry":"exactly_once"}


def replay_scrapes(binary, previous=None):
    """A crash can leave old and compact records in the same active log."""
    with tempfile.TemporaryDirectory(prefix="zm-scrapes-") as tmp:
        db = Instance(previous or binary, Path(tmp))
        def scrape(k):
            return b"".join(series({"__name__":"scrapes_total", "instance":str(i)},
                                   [(db.stamp+k*1000, 10*i+k)]) for i in range(2000))
        def check(count):
            rows = query(db.base, "scrapes_total[2m]")
            assert {row["metric"]["instance"] for row in rows} == {str(i) for i in range(2000)}
            assert len(rows) == 2000
            for row in rows:
                i = int(row["metric"]["instance"])
                expected = [[db.stamp//1000+k, str(10*i+k)] for k in range(count)]
                assert row["values"] == expected, (i,row["values"])
        sizes = []
        for k in range(2):
            with db.server() as proc:
                if k:
                    check(k)
                else:
                    assert not query(db.base, "scrapes_total")
                wal = next((db.root/"data/shards/0000/tenants/101").glob("wal-*.log"))
                initial = wal.stat().st_size
                assert write(db.base, scrape(k))[0] == 204
                sizes.append(wal.stat().st_size-initial)
                proc.kill()
                proc.wait(10)
            db.cmd[0] = binary
        with db.server():
            check(2)
            assert write(db.base, scrape(1))[0] == 204
            check(2)
        return {"stage":"scrape_replay", "series":2000, "kills":2, "wal_bytes":sizes,
                "upgrade":bool(previous), "retry":"exactly_once"}


def disk_limit(binary):
    with tempfile.TemporaryDirectory(prefix="zm-limit-") as tmp:
        db = Instance(binary, Path(tmp))
        with db.server() as proc:
            db.record(0)
            wal = next((db.root / "data/shards/0000/tenants/101").glob("wal-*.log"))
            # The next header fits, the new body does not. This file size
            # limit is applied only to this server process.
            size = wal.stat().st_size + 22
            resource.prlimit(proc.pid, resource.RLIMIT_FSIZE, (size, size))
            status, headers, _ = write(db.base, db.payload(1))
            assert status == 503 and headers.get("Retry-After") == "1", status
            assert http(db.base + "/-/ready")[0] == 503
            # Both logging streams also hit the file limit. Readiness must
            # be revoked by the storage error, even if logging fails.
            assert b"zerometrics_up 0" in http(db.base + "/metrics")[2]
            db.verify([0])
        with db.server():
            db.verify([0])
            db.record(1)
            db.verify([0, 1])
        return {"stage": "disk_limit", "write": status, "previous_readable": True, "retry": "exactly_once"}

def rollup(binary,stage):
    with tempfile.TemporaryDirectory(prefix="zm-window-") as tmp:
        db=Instance(binary,Path(tmp))
        tenancy.local(db.root, tenants=[dict(id="101", name="test", policy=dict(tiers=[
            dict(name="fast",interval="2s",retention="5m")]))])
        db.stamp=db.stamp//2000*2000
        with db.server(stage) as proc:
            for k in (0,1,2,4,6,8,10):
                db.record(k)
            try:db.checkpoint()
            except (OSError,ConnectionError):pass
            assert proc.wait(timeout=10)==-signal.SIGKILL,stage
        with db.server():
            db.verify(db.ledger)
            def maxima():
                return [v for _,v in query(db.base,"crash_total:zm:fast:max[2m]")[0]["values"]]
            assert maxima()==["2","3","5","7","9","11"]
            db.record(3)
            assert maxima()==["2","4","5","7","9","11"]
            assert db.checkpoint()[0]==200
        with db.server():
            db.verify(sorted(db.ledger))
            assert maxima()==["2","4","5","7","9","11"]
        return {"stage":stage,"windows":6,"survived":len(db.ledger),"late_repair":True}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, help="cargo build --features fault-injection --bin zerometrics")
    parser.add_argument("--previous-binary", help="optional older binary for the initial WAL frame")
    args = parser.parse_args()
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("Run in OrbStack Linux")
    print(json.dumps(replay_scrapes(args.binary,args.previous_binary)),flush=True)
    print(json.dumps(interrupted_dictionary(args.binary)),flush=True)
    for stage in ("wal_header", "wal_before_publish", "published_before_response", "after_ack",
                  "checkpoint_before_commit", "checkpoint_before_reclaim", "checkpoint_after_reclaim",
                  "merge_before_reclaim"):
        print(json.dumps(kill(args.binary, stage)), flush=True)
    print(json.dumps(disk_limit(args.binary)), flush=True)
    for stage in ("rollup_before_manifest","rollup_after_manifest"):
        print(json.dumps(rollup(args.binary,stage)),flush=True)


if __name__ == "__main__":
    main()
