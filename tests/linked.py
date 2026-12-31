"""Compare the linked ELF text to the checked Zerolang leaves. Run at repo root."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile


ZERO = os.environ.get("ZERO", "zero")


def output(*args):
    return subprocess.check_output(args, text=True)


def check(binary):
    if "orbstack" not in os.uname().release.lower() or not __debug__:
        sys.exit("Run in OrbStack Linux with Python assertions enabled")
    with binary.open("rb") as fp, tempfile.TemporaryDirectory() as tmp:
        digest = hashlib.file_digest(fp, "sha256").hexdigest()
        fp.seek(0)
        raw = fp.read(64)
        assert raw[:6] == b"\x7fELF\x02\x01"
        arch = {62: "x86_64", 183: "aarch64"}[int.from_bytes(raw[18:20], "little")]
        # Map runtime symbol addresses to offsets within read-execute PT_LOAD segments.
        prog = struct.unpack_from("<Q", raw, 32)[0]
        size, count = struct.unpack_from("<HH", raw, 54)
        text = []
        for i in range(count):
            fp.seek(prog+i*size)
            kind, flags, offset, address, _, length, _, _ = struct.unpack("<IIQQQQQQ", fp.read(56))
            if kind == 1 and flags == 5:
                text.append((address, address+length, offset))
        symbols = {}
        for line in output(arch+"-linux-gnu-nm", "--defined-only", binary).splitlines():
            fields = line.split()
            if len(fields) == 3 and fields[1] in {"t", "T"} and fields[2].startswith("zm_"):
                symbols[fields[2]] = int(fields[0], 16)
        leaves = {}
        for file in sorted(Path("kernels").glob(f"*.{arch}.hex")):
            name = file.name.partition(".")[0]
            target = f"linux-{arch}"
            args = ["--file", file, "--target", target, "--compact"]
            contract = file.with_suffix(".json")
            extra = []
            if contract.is_file():
                profile = json.loads(contract.read_text())["isa_profile"]
                extra = ["--contract", contract]
            elif arch == "aarch64":
                profile = "zerolang-neon-arm64-v1"
            elif name in {"variation", "first_stale", "inversions", "value_inversions"}:
                profile = "zerolang-leaf-v1"
            else:
                profile = "zerolang-simd-v1"
            info = json.loads(output(ZERO, "verify-leaf", *args, "--profile", profile, *extra))
            assert info["ok"] and info["code"] == "verified"
            packed = Path(tmp)/(name+".bin")
            output(ZERO, "pack", "--file", file, "--out", packed, "--compact")
            code = packed.read_bytes()
            assert info["bytes"] == len(code) > 0
            pc = symbols["zm_"+name]
            region, = [(lo, pos) for lo, hi, pos in text if lo <= pc and pc+len(code) <= hi]
            fp.seek(region[1]+pc-region[0])
            assert fp.read(len(code)) == code, f"{name} differs from verified bytes"
            leaves[name] = dict(bytes=len(code), sha256=hashlib.sha256(code).hexdigest(),
                                linked_at=hex(pc), segment="R-X", profile=profile)
        assert leaves
        return dict(arch=arch, binary_sha256=digest, zero=output(ZERO, "version").strip(),
                    verified_and_linked=len(leaves), kernels=leaves)


if __name__ == "__main__":
    print(json.dumps(check(Path(sys.argv[1])), indent=2))
