#!/usr/bin/env python3
"""Roll a compatible build through one deployment. See docs/upgrade.md."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def check(test, error):
    if not test:
        raise RuntimeError(error)


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def publish(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w") as f:
        json.dump(data, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def execute(cmd, timeout):
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
    check(result.returncode == 0, f"{cmd[0]} failed: {result.stderr[-900:]}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


class Upgrade:
    def __init__(self, opts):
        self.o = opts
        self.current = opts.current.resolve(strict=True)
        self.candidate = opts.candidate.resolve(strict=True)
        self.old, self.new = sha(self.current), sha(self.candidate)
        self.identity = dict(current=self.old, candidate=self.new, config=sha(opts.config))
        self.state = None
        self.installing = None

    def admin(self, op, *extra, binary=None):
        return execute([binary or self.current, "--config", self.o.config, "--role", "zm-admin",
                        "--node-id", self.o.admin, "--operation", op, "--admin-timeout",
                        f"{self.o.timeout}s", *extra], self.o.timeout+5)

    def hook(self, action, node, *args):
        return execute([self.o.hook, action, node, *args], self.o.timeout)

    def probe(self, node, expected, optional=False):
        result = self.hook("status", node)
        check(result.get("node") == node, f"wrong service identity for {node}")
        if optional and result.get("active") is False:
            return False
        check(result.get("ready") is True and result.get("sha256") == expected,
              f"{node} is unready or running an unexpected binary")
        return True

    def plan(self):
        first, second = [self.admin("build-info", binary=b) for b in (self.current, self.candidate)]
        versions = [m.pop("version") for m in (first, second)]
        check(first == second and first["protocol"] == 6,
              "different layouts, architectures or protocol versions")
        parsed = [
            tuple(int(x) for x in v.split("."))
            for v in versions
            if re.fullmatch(r"0\.[67]\.[0-9]+", v)
        ]
        check(len(parsed) == 2 and parsed[0] <= parsed[1],
              "only forward upgrades within the 0.6/0.7 release line are supported")
        check(self.old != self.new, "candidate already installed")
        status = self.admin("preflight", binary=self.candidate)
        check(status["completed"] and not status["route"]["pending"],
              "finish configuration activation and slot transfers first")
        storage = sorted(status["storage"].values())
        clients = status["clients"]
        gateways = sorted(n for n in clients if n.startswith(("select-", "insert-")))
        services = storage + gateways
        for node in services:
            self.probe(node, self.old)
        for node in sorted(n for n in clients if n.startswith("repair-")):
            if self.probe(node, self.old, optional=True):
                services.append(node)
        return dict(**self.identity, versions=versions, cluster=status["cluster_id"], storage=storage,
                    route=status["route"], mode=status["write_mode"], order=services,
                    generation=status["generation"], digest=status["configuration_digest"],
                    touched=[], phase="planned")

    def save(self, phase):
        self.state["phase"] = phase
        publish(self.o.state, self.state)

    def verify(self, healthy=True):
        check(sha(self.o.config) == self.identity["config"], "deployment file changed")
        status = self.admin("preflight" if healthy else "status")
        check(status["configuration_digest"] == self.state["digest"]
              and status["generation"] == self.state["generation"]
              and status["route"] == self.state["route"], "routing or policy changed")
        # Rolling back a failed install can observe the one offline node.
        # A newer deployment or a partition must still stop this operator.
        check(len(status["members"]) > len(self.state["storage"])//2,
              "cannot confirm deployment on a storage majority")

    def switch(self, node, binary, expected):
        check(sha(binary) == expected and sha(self.o.config) == self.identity["config"],
              "binary or configuration changed during upgrade")
        self.installing = node
        self.hook("install", node, binary)
        self.probe(node, expected)
        self.installing = None
        self.verify()
        if node in self.state["storage"]:
            self.admin("repair")
            self.verify()
        print(f"{node} ready, RF3 verified", file=sys.stderr, flush=True)

    def rollback(self):
        self.save("rolling-back")
        # Stop here if even the previous image cannot recover this member.
        # Never take a second storage node down during a failed recovery.
        while self.state["touched"]:
            node = self.state["touched"][-1]
            self.verify(healthy=False)
            if self.installing != node:
                result = self.hook("status", node)
                check(result.get("node") == node and (
                    result.get("active") is False or
                    result.get("sha256") in (self.new, self.old)),
                    f"refusing to replace an unexpected build on {node}")
            self.switch(node, self.current, self.old)
            self.state["touched"].pop()
            self.save("rolling-back")
            self.verify()
        self.save("rolled-back")

    def run(self):
        # The same local deployment file serializes this release pipeline
        # with zm-admin publish. Every step also revalidates the signed
        # generation on storage; no cluster-wide mutable lock exists.
        with self.o.config.open("rb") as deployment:
            fcntl.flock(deployment, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if self.o.rollback:
                self.state = json.loads(self.o.state.read_text())
                check(all(self.state[k] == v for k,v in self.identity.items()), "wrong binaries or deployment")
                self.verify(healthy=False)
                if self.state["phase"] == "completed":
                    for node in self.state["touched"]:
                        self.probe(node, self.new)
                self.rollback()
                return self.state
            self.state = self.plan()
            if not self.o.apply:
                return self.state
            check(not self.o.state.exists(), "specify a new --state path, or use --rollback")
            self.save("planned")
            self.verify()
            try:
                self.admin("repair")
                for node in self.state["order"]:
                    self.probe(node, self.old)
                    self.verify()
                    self.state["touched"].append(node)
                    self.save("installing")
                    self.switch(node, self.candidate, self.new)
                for node in self.state["order"]:
                    self.probe(node, self.new)
                self.verify()
                self.save("completed")
            except BaseException as failure:
                print(f"upgrade failed ({failure}), restoring previous build", file=sys.stderr)
                self.rollback()
                raise
            return self.state


def options(argv):
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("config","current","candidate","hook","state"):
        p.add_argument("--"+name, type=Path, required=True)
    p.add_argument("--admin", default="admin-0")
    p.add_argument("--timeout", type=int, default=1800, help="step timeout (seconds)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="restart one verified service at a time")
    mode.add_argument("--rollback", action="store_true")
    o = p.parse_args(argv)
    if not 15 <= o.timeout <= 86400:
        p.error("--timeout must be 15..86400")
    o.hook = o.hook.resolve()
    return o


def main():
    opts = options(sys.argv[1:])
    if opts.apply or opts.rollback:
        with (opts.state.parent / (opts.state.name+".lock")).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = Upgrade(opts).run()
    else:
        result = Upgrade(opts).run()
    print(json.dumps(result))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
