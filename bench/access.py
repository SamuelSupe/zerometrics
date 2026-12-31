"""One isolated, tenant-bound identity per local functional or load trial."""
import json
import os
from pathlib import Path
import sys
import tempfile
from urllib.request import Request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
import tenancy

_scratch = None
_origins = set()


def configure(origins, grpc=None):
    global _scratch, _origins
    if _scratch is not None:
        _scratch.cleanup()
    _scratch = tempfile.TemporaryDirectory(prefix="zm-credentials-")
    _origins = set(origins)
    directory = Path(_scratch.name)
    info = dict(id="101", token=tenancy.bearer(scope="write read"), origins=sorted(_origins), grpc=grpc or "")
    (directory / "client.json").write_text(json.dumps(info))
    return directory


def standalone(base, source=None, *, window=None, grpc=None):
    directory = configure([base], grpc)
    # Only the trial key is used, even if a supplied template has production
    # auth settings. Keep the key and client file outside all report trees.
    config = {}
    if source:
        import yaml
        config = yaml.safe_load(Path(source).read_text())
    tenants = config.pop("tenants", [dict(id="101", name="benchmark")])
    if len(tenants) != 1 or tenants[0]["id"] != "101":
        raise ValueError("benchmark configuration requires one explicit tenant 101")
    if window is not None:
        tenants[0].setdefault("policy", {})["backfill_window"] = window
    config.setdefault("cluster_id", "bench-03")
    config.update(tenancy.platform(directory, tenants))
    path = directory / "standalone.json"
    path.write_text(json.dumps(config))
    return str(path)


def cluster(c):
    root = configure([c.urls[n] for n in c.inserts + c.selects])
    return dict(os.environ, ZM_BENCH_AUTH=str(root / "client.json"))


def systemd():
    if _scratch is None:
        return []
    return ["--setenv=ZM_BENCH_AUTH=" + str(Path(_scratch.name) / "client.json")]


def request(base, path, data=None):
    req = Request(base + path, data=data)
    if base in _origins:
        for key, value in tenancy.headers().items():
            req.add_unredirected_header(key, value)
    return req


def baseline(window=None):
    tenant = dict(id="101", name="benchmark")
    if window is not None:
        tenant["policy"] = dict(backfill_window=window)
    return dict(cluster_id="bench-03", tenants=[tenant],
                auth=dict(issuer="test-issuer", audience="zerometrics"))


def settings(command):
    """Retain only recognized, non-secret trial settings once scratch files disappear."""
    if "--config" not in command:
        return None
    if command.count("--config") != 1 or _scratch is None:
        return dict(custom=True)
    path = Path(command[command.index("--config")+1])
    if path != Path(_scratch.name)/"standalone.json":
        return dict(custom=True)
    cfg = json.loads(path.read_text())
    cfg["auth"].pop("key_ref")
    return cfg if cfg in (baseline(), baseline("48h")) else dict(custom=True)


def standard_flags(flags, recorded, window=None):
    if "--config" not in flags:
        return flags
    if recorded != baseline(window) or flags.count("--config") != 1:
        raise ValueError("not the default isolated tenant profile")
    i = flags.index("--config")
    if i+1 == len(flags) or Path(flags[i+1]).name != "standalone.json":
        raise ValueError("invalid trial config path")
    return flags[:i]+flags[i+2:]
