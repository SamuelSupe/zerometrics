"""Ephemeral deployment credentials for the OrbStack integration suites."""
import base64
from contextlib import contextmanager
import hashlib
import hmac
import json
from pathlib import Path
import secrets
import time

KEY = secrets.token_bytes(32)
SIGNER = None


@contextmanager
def issuer(signer):
    global SIGNER
    old, SIGNER = SIGNER, signer
    try:
        yield
    finally:
        SIGNER = old


SCOPES = "write read operate platform archive export restore delete grant"


def bearer(tenant="101", epoch=1, scope=SCOPES, **claims):
    def encode(value):
        return base64.urlsafe_b64encode(value).strip(b"=")
    data = dict(iss="test-issuer", aud="zerometrics", exp=int(time.time())+3600, sub="test-runner",
                tenant=tenant, auth_epoch=epoch, scope=scope)
    data.update(claims)
    if SIGNER is not None:
        body = encode(b'{"alg":"EdDSA","typ":"JWT"}') + b"." + encode(json.dumps(data).encode())
        return (body + b"." + encode(SIGNER.sign(body))).decode()
    body = encode(b'{"alg":"HS256","typ":"JWT"}') + b"." + encode(json.dumps(data).encode())
    return (body + b"." + encode(hmac.new(KEY, body, hashlib.sha256).digest())).decode()


def headers(tenant="101", epoch=1, scope=SCOPES, **claims):
    return {"Authorization": "Bearer " + bearer(tenant, epoch, scope, **claims),
            "X-Scope-OrgID": tenant}


def metadata(*args, **kwargs):
    return tuple((k.lower(), v) for k, v in headers(*args, **kwargs).items())


def platform(root, tenants=None):
    root = Path(root)
    root.mkdir(exist_ok=True, parents=True)
    key = root/"test.issuer"
    key.write_bytes(KEY)
    key.chmod(0o600)
    return dict(auth=dict(issuer="test-issuer", audience="zerometrics", key_ref=str(key.absolute())),
                tenants=tenants or [dict(id="101", name="acceptance")])


def local(root, *, tenants=None, **config):
    path = Path(root)/"standalone.json"
    values = dict(cluster_id="test-standalone", **platform(root, tenants))
    values.update(config)
    path.write_text(json.dumps(values))
    return str(path)
