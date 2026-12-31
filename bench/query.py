#!/usr/bin/env python3
"""One reproducible read trial, or preparation of its immutable source database."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

import access
import device
import verify
from run import drain, limited, new_port, ready, resource, snapshot


def digest(file):
    with open(file, "rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n")


def stop(service):
    subprocess.run(["systemctl", "--user", "stop", service], stderr=subprocess.DEVNULL)


def command(a, db, base, exe):
    addr = base.removeprefix("http://")
    if a.target == "vm":
        args = [exe, "-storageDataPath=" + str(db), "-httpListenAddr=" + addr,
                "-search.maxConcurrentRequests=8", "-search.latencyOffset=0s",
                "-inmemoryDataFlushInterval=1s"]
        if a.profile != "dashboard":
            args.append("-search.disableCache")
    else:
        args = [exe, "--data-dir", str(db), "--http-addr", addr, "--grpc-addr", "127.0.0.1:0",
                "--expected-series", str(a.series + 1000*a.panels), "--wal", "async",
                "--config", access.standalone(base, a.config, window="48h")]
        if a.profile != "dashboard":
            args.append("--no-query-cache")
        if a.config:
            shutil.copyfile(a.config, a.output/"settings.yaml")
    return args + a.server_flag


def clients(a, gen, base, uid):
    common = [gen, "query", "-url", base, "-base-ms", str(a.base_ms), "-series", str(a.series),
              "-seconds", str(a.seconds), "-panels", str(a.panels)]
    if a.profile == "seed":
        loads = {"seed": common + ["-action", "seed", "-workers", "16"]}
    elif a.profile == "audit":
        loads = {"audit": common + ["-action", "audit", "-workers", "4"]}
    else:
        barrier = str(a.output/"start")
        loads = {"reader": common + ["-profile", a.profile, "-workers", str(a.workers), "-barrier", barrier]}
        if a.profile == "mixed":
            loads["writer"] = [gen, "-url", base, "-base-ms", str(a.base_ms),
                               "-series", str(a.series), "-seconds", str(a.seconds),
                               "-rate", str(a.rate), "-workers", "32", "-warm", "0",
                               "-continue-counter", "-barrier", barrier]
    return {name: limited(uid + "-" + name, 4, 6) + ["--wait", "--pipe"] + cmd
            for name, cmd in loads.items()}


def run_loads(a, db, base, uid, loads):
    out = a.output
    with contextlib.ExitStack() as stack:
        running = {}
        for name, cmd in loads.items():
            log = stack.enter_context((out/f"{name}.log").open("w"))
            result = stack.enter_context((out/f"{name}.json").open("w"))
            running[name] = subprocess.Popen(cmd, stdout=result, stderr=log)
            stack.callback(stop, uid + "-" + name)

        def finished():
            for name, p in running.items():
                if p.poll() not in (None, 0):
                    raise RuntimeError(f"{name} failed\n" + (out/f"{name}.log").read_text()[-900:])
            return all(p.poll() is not None for p in running.values())

        def sample(log):
            obs = snapshot(base, uid, db)
            for name in running:
                try:
                    obs[name] = resource(uid + "-" + name)
                except FileNotFoundError:
                    obs[name] = {}
            print(json.dumps(obs), file=log, flush=True)

        with (out/"samples.jsonl").open("x") as log:
            before = time.monotonic()
            if "reader" in loads:
                while not all((out/("start." + k)).exists() for k in running):
                    if finished() or time.monotonic() - before > 175:
                        raise RuntimeError("client preparation failed")
                    time.sleep(.1)
                sample(log)
                start = int(time.time()*1000) + 800
                (out/"clock").write_text(str(start))
                (out/"clock").replace(out/"start")
                print("clock", start, "preflight_s", round(time.monotonic() - before, 2), flush=True)
            then = time.monotonic()
            while not finished():
                limit = 350 if a.profile == "seed" else 540 if a.profile == "audit" else a.seconds + 65
                if time.monotonic() - then > limit:
                    raise TimeoutError("load did not terminate")
                sample(log)
                time.sleep(3)
            sample(log)
    return {name: json.loads((out/f"{name}.json").read_text()) for name in loads}


def run(a, db):
    out = a.output
    base = f"http://127.0.0.1:{new_port()}"
    uid = f"zm-query-{os.getpid()}"
    exe = shutil.which(a.binary or ("victoria-metrics-prod" if a.target == "vm" else "zerometrics"))
    gen = shutil.which(a.client)
    if not exe or not gen:
        raise ValueError("missing server or generator")
    server = limited(uid, 8, 16) + ["-p", "StandardOutput=append:" + str(out/"server.log"),
                                  "-p", "StandardError=inherit"] + command(a, db, base, exe)
    loads = clients(a, gen, base, uid)
    version = subprocess.check_output([exe, "-version" if a.target == "vm" else "--version"],
                                      stderr=subprocess.STDOUT, text=True).strip()
    manifest = dict(server=server, clients=loads, target=a.target, profile=a.profile, version=version,
                    server_sha256=digest(exe), generator_sha256=digest(gen), series=a.series,
                    origin_ms=a.base_ms, panels=a.panels, seconds=a.seconds, cpus=os.cpu_count(),
                    arch=os.uname().machine, kernel=os.uname().release, mount=device.mount(db))
    if a.target == "zm":
        manifest["tenant_settings"] = access.settings(server)
    if a.profile != "seed":
        manifest["fixture"] = json.loads((a.fixture/"fixture.json").read_text())
    save(out/"commands.json", manifest)
    path = "/health" if a.target == "vm" else "/-/ready"
    report = {}
    try:
        subprocess.run(server, check=True)
        report["ready_s"] = ready(base, uid, path)
        print(a.target, a.profile, "ready_s", round(report["ready_s"], 3), flush=True)
        results = run_loads(a, db, base, uid, loads)
        if "audit" in results:
            print("verified raw history", results["audit"], flush=True)
            if results["audit"]["samples_checked"] != manifest["fixture"]["points"]:
                raise AssertionError("incorrect raw input count")
        if "reader" in results:
            r = results["reader"]
            print("verified", r["completed_in_window"], "qps", round(r["qps"], 2),
                  "p99_ms", r["query"]["p99_ms"], "backpressure_ms", r["check_wait_ms"], flush=True)
        if "writer" in results:
            w = results["writer"]
            if (w["stopped"] or w["write"]["failures"] or w["samples"] != a.rate*a.seconds
                    or abs(w["measured_start_ms"] - r["start_ms"]) > 1):
                raise AssertionError("paired write count or start mismatch")
        if a.profile in ("seed", "mixed"):
            report["drain"] = drain(base, uid, db, a.target, out, 120)
            if not report["drain"]["drained"]:
                raise RuntimeError("pending data after drain")
            print("drain_s", round(report["drain"]["seconds"], 3), flush=True)
        if a.profile == "mixed":
            stop(uid)
            subprocess.run(server, check=True)
            report["restart_s"] = ready(base, uid, path)
            # The seed contains a separate registration point and dense
            # history, neither of which is part of the live send count.
            state = dict(w, round=1, panel_seed=manifest["fixture"]["panel_history"])
            report["audit"] = verify.audit(base, state, a.panels, a.audit, auth=a.target == "zm")
            print("audit", report["audit"], flush=True)
            if report["audit"]["bad_pools"]:
                raise AssertionError("incorrect retained count")
        report["final"] = snapshot(base, uid, db)
        if digest(exe) != manifest["server_sha256"] or digest(gen) != manifest["generator_sha256"]:
            raise RuntimeError("binary changed during trial")
    finally:
        stop(uid)
        save(out/"recovery.json", report)
    if a.profile == "seed":
        seed = dict(results["seed"], target=a.target, server_sha256=manifest["server_sha256"],
                    generator_sha256=manifest["generator_sha256"])
        save(a.fixture/"fixture.json", seed)
        print("seeded", seed, flush=True)


def main():
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("Use local OrbStack Linux")
    parser = argparse.ArgumentParser()
    parser.add_argument("target", choices=["zm", "vm"])
    parser.add_argument("profile", choices=["seed", "audit", "range", "high", "mixed", "dashboard"])
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--base-ms", type=int, help="required for seed, shared by both systems")
    parser.add_argument("--binary")
    parser.add_argument("--client", default="zmbench")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--server-flag", action="append", default=[])
    parser.add_argument("--seconds", type=int, default=300)
    parser.add_argument("--workers", type=int)
    parser.add_argument("--series", type=int, default=10_000_000)
    parser.add_argument("--rate", type=int, default=1_000_000)
    parser.add_argument("--panels", type=int, default=50)
    parser.add_argument("--audit", default="all")
    a = parser.parse_args()
    a.output, a.fixture = a.output.resolve(), a.fixture.resolve()
    if not 1 <= a.seconds <= 600:
        parser.error("a trial lasts at most 600 seconds")
    a.output.mkdir(parents=True, exist_ok=False)
    if a.profile == "seed":
        if not a.base_ms or a.base_ms % 30000:
            parser.error("choose a shared 30s-aligned --base-ms")
        a.fixture.mkdir(parents=True, exist_ok=False)
        (a.fixture/"db").mkdir()
        run(a, a.fixture/"db")
    else:
        seed = json.loads((a.fixture/"fixture.json").read_text())
        if seed["target"] != a.target or a.base_ms and seed["origin_ms"] != a.base_ms:
            parser.error("fixture mismatch")
        a.series, a.panels, a.base_ms = seed["counter_series"], seed["panels"], seed["origin_ms"]
        a.workers = a.workers or (a.panels if a.profile == "dashboard" else 8)
        with tempfile.TemporaryDirectory(dir=a.fixture.parent, prefix="zm-trial-") as tmp:
            db = Path(tmp)/"db"
            subprocess.run(["cp", "-a", "--reflink=auto", a.fixture/"db", db], check=True)
            run(a, db)


if __name__ == "__main__":
    main()
