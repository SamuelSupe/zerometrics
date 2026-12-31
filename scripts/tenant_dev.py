#!/usr/bin/env python3
"""Issue short-lived, single-purpose credentials for the loopback examples."""
import argparse
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import tempfile
import time

SCOPES = ("write", "read", "operate", "archive", "platform", "export", "restore", "delete", "grant")


def sign(key, tenant, epoch, scope):
    def encode(value):
        return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).rstrip(b"=")
    asymmetric = not isinstance(key, bytes)
    header = encode({"alg": "EdDSA" if asymmetric else "HS256", "typ": "JWT"})
    payload = encode(dict(sub="local-"+scope, iss="zm-dev", aud="zerometrics",
                          exp=int(time.time())+3600, tenant=tenant, auth_epoch=epoch, scope=scope))
    body = header + b"." + payload
    signature = key.sign(body) if asymmetric else hmac.new(key, body, hashlib.sha256).digest()
    mac = base64.urlsafe_b64encode(signature).rstrip(b"=")
    return (body + b"." + mac).decode()


def save(path, text):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as stream:
        stream.write(text)
    os.replace(stream.name, path)


def main():
    if "orbstack" not in os.uname().release.lower():
        raise SystemExit("Run in OrbStack Linux")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=Path("run/local/auth"))
    parser.add_argument("--init", action="store_true", help="create a new signing key, never replace one")
    parser.add_argument("--cluster", action="store_true", help="use a separate Ed25519 JWT key for v5")
    parser.add_argument("--tenant", default="101")
    parser.add_argument("--epoch", type=int, default=1)
    args = parser.parse_args()
    if not (args.tenant.isascii() and args.tenant.isdecimal() and not args.tenant.startswith("0")
            and int(args.tenant) < 2**64 and 0 <= args.epoch < 2**64):
        parser.error("use a canonical positive tenant ID and a nonnegative epoch")
    os.umask(0o077)
    key_path = args.dir/("issuer.ed25519" if args.cluster else "issuer.key")
    if args.cluster:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    if args.init:
        args.dir.mkdir(parents=True, exist_ok=True)
        if key_path.exists() or args.cluster and (args.dir/"issuer.pub").exists():
            parser.error("signing key already exists, omit --init to renew client files")
        with key_path.open("xb") as stream:
            stream.write(secrets.token_bytes(32))
    if not key_path.is_file():
        parser.error("no signing key, use --init for a new local example")
    key = key_path.read_bytes()
    if len(key) < 32:
        parser.error("invalid signing key")
    if args.cluster:
        key = Ed25519PrivateKey.from_private_bytes(key)
        public = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        if args.init:
            with (args.dir/"issuer.pub").open("xb") as stream:
                stream.write(public)
        elif (args.dir/"issuer.pub").read_bytes() != public:
            parser.error("the issuer public key does not match the local signing key")
    for scope in SCOPES:
        token = sign(key, args.tenant, args.epoch, scope)
        save(args.dir/f"{args.tenant}.{scope}.token", token)
        save(args.dir/f"{args.tenant}.{scope}.headers",
             f"X-Scope-OrgID: {args.tenant}\nAuthorization: Bearer {token}\n")
    print(f"Local tenant {args.tenant} epoch {args.epoch}, credentials valid for 1 hour in {args.dir}")


if __name__ == "__main__":
    main()
