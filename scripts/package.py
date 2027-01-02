#!/usr/bin/env python3
"""Package ZeroMetrics & ZeroAgent Linux binaries, configs, systemd units, and notices (.tar.gz, .deb, .rpm)."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib

COMPANION_BINS = ("zm-storage", "zm-insert", "zm-select", "zm-ops", "zeroagent")
# Standalone `zeroagent` ships in its own collision-free .deb/.rpm packages
# while remaining included in the full `zerometrics-*.tar.gz` bundle.
ZEROMETRICS_PKG_EXCLUDED_BINS = frozenset({"zeroagent"})
SYSTEMD_UNITS = (
    "zerometrics.service",
    "zerometrics-storage.service",
    "zerometrics-insert.service",
    "zerometrics-select.service",
)
REPO_URL = "https://github.com/SamuelSupe/zerometrics"
MAINTAINER = "ZeroMetrics Maintainers <maintainers@zerometrics.dev>"
SUMMARY = "High-performance Prometheus & OTLP time-series database"
DESCRIPTION = (
    "ZeroMetrics is a standalone and shared-nothing clustered Prometheus & OTLP\n"
    "time-series database featuring native Linux io_uring storage I/O, statically\n"
    "verified Zerolang SIMD kernels, pure-Rust PromQL execution, and multi-tenant\n"
    "cold/hot tiering."
)
ZEROAGENT_SUMMARY = "Lightweight high-performance Prometheus & OTLP metric collector for ZeroMetrics"
ZEROAGENT_DESCRIPTION = (
    "ZeroAgent is a lightweight, high-throughput Prometheus, OTLP, and multi-protocol\n"
    "metric collector for ZeroMetrics. It provides drop-in prometheus.yml scraping\n"
    "with 6 service discoveries, consistent-hash cluster scrape sharding, 3-stage\n"
    "relabeling with live /relabel-debug, edge stream aggregation and deduplication,\n"
    "ZMSPOOL1 io_uring persistent disk spooling, and Remote Write v1/v2 (Zstd/Snappy)\n"
    "fanout."
)


def output(*args, **kw):
    return subprocess.check_output(args, text=True, **kw).strip()


def digest(file: Path) -> str:
    with file.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def elf_arch(binary: Path) -> str:
    with binary.open("rb") as f:
        header = f.read(20)
    if header[:6] != b"\x7fELF\x02\x01":
        sys.exit(f"expected little-endian ELF64 binary: {binary}")
    machine = int.from_bytes(header[18:20], "little")
    if machine not in (183, 62):
        sys.exit(f"unsupported ELF machine {machine} in {binary}")
    return {183: "aarch64", 62: "x86_64"}[machine]


def copies(src: Path, dest: Path) -> bool:
    paths = [
        f
        for f in src.iterdir()
        if f.is_file()
        and f.name.upper().startswith(("LICENSE", "NOTICE", "COPYING", "COPYRIGHT", "UNLICENSE"))
    ]
    if not paths:
        return False
    dest.mkdir(parents=True, exist_ok=True)
    for f in paths:
        shutil.copyfile(f, dest / f.name)
    return True


def operator_docs(root: Path) -> None:
    shutil.copytree(
        "docs",
        root / "docs",
        ignore=shutil.ignore_patterns("evidence", "__pycache__", "._*"),
    )
    # Older design notes refer to files shipped only in the source archive.
    source = re.compile(r"\[([^\]\n]+)\]\(\.\./((?:src|tests|bench|promql)/[^)\s]+)\)")
    for page in (root / "docs").rglob("*.md"):
        if page.name.startswith("._"):
            continue
        text, count = source.subn(r"\1（源码 `\2`）", page.read_text(encoding="utf-8"))
        if count:
            page.write_text(text, encoding="utf-8")


def notices(base: Path, arch: str, *, include_go: bool = True) -> None:
    rust = Path(output("rustc", "--print", "sysroot")) / "share/doc/rust"
    rust_dest = base / "rust"
    shutil.copytree(rust / "licenses", rust_dest / "licenses")
    shutil.copyfile(rust / "COPYRIGHT-library.html", rust_dest / "COPYRIGHT-library.html")
    metadata = json.loads(
        output(
            "cargo",
            "metadata",
            "--locked",
            "--offline",
            "--filter-platform",
            f"{arch}-unknown-linux-gnu",
            "--format-version=1",
        )
    )
    registry = [p for p in metadata["packages"] if p["source"]]
    by_name = {p["name"]: Path(p["manifest_path"]).parent for p in registry}
    with (rust_dest / "packages.tsv").open("w") as index:
        print("Package\tVersion\tLicense\tSource", file=index)
        for p in sorted(registry, key=lambda x: x["name"]):
            name = p["name"]
            print(name, p["version"], p["license"], p.get("repository", ""), sep="\t", file=index)
            src = Path(p["manifest_path"]).parent
            dest = rust_dest / f'{name}-{p["version"]}'
            if copies(src, dest):
                continue
            if name in ("tonic-prost", "tonic-prost-build") and copies(by_name["tonic"], dest):
                continue
            # The published fxhash 0.2.1 crate keeps its dual-license notice
            # in lib.rs. Retain the attribution and include the Apache text.
            if name == "fxhash" and p["license"] == "Apache-2.0/MIT":
                notice = (src / "lib.rs").read_text().split("//!", 1)[0].strip()
                if "Licensed under the Apache License" not in notice:
                    raise ValueError("missing fxhash notice")
                dest.mkdir()
                (dest / "NOTICE").write_text(notice + "\n")
                shutil.copyfile(rust / "licenses/Apache-2.0.txt", dest / "LICENSE")
            elif p["license"] == "Apache-2.0":
                dest.mkdir()
                shutil.copyfile(rust / "licenses/Apache-2.0.txt", dest / "LICENSE")
            else:
                raise ValueError("missing license: " + name)
    if not include_go:
        return
    goroot = Path(output("go", "env", "GOROOT"))
    copies(goroot, base / "go/runtime")
    env = dict(os.environ, GOARCH="arm64" if arch == "aarch64" else "amd64", GOOS="linux", CGO_ENABLED="1")

    def dependencies(cwd, target, cgo):
        return output(
            "go",
            "list",
            "-mod=readonly",
            "-deps",
            "-f",
            "{{if .Module}}{{if not .Module.Main}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}{{end}}",
            target,
            cwd=cwd,
            env=dict(env, CGO_ENABLED=cgo),
        ).splitlines()

    modules = dependencies("bench", "./cmd/zmmigrate", "0")
    for line in sorted(set(modules)):
        if not line:
            continue
        module, version, path = line.split(" ", 2)
        if not copies(Path(path), base / "go" / (module + "@" + version)):
            raise ValueError("missing license: " + module)


def write_sha256_sidecar(artifact: Path) -> str:
    checksum = digest(artifact)
    artifact.with_name(artifact.name + ".sha256").write_text(f"{checksum}  {artifact.name}\n")
    return checksum


def discover_binaries(primary: Path, arch: str) -> dict[str, Path]:
    found = {"zerometrics": primary}
    parent = primary.parent
    for name in COMPANION_BINS:
        cand = parent / name
        if cand.is_file():
            cand_arch = elf_arch(cand)
            if cand_arch != arch:
                sys.exit(f"architecture mismatch for {cand}: expected {arch}, got {cand_arch}")
            found[name] = cand
    return found


def strip_debug(binary: Path, arch: str) -> None:
    """Strip DWARF debug info from a staged ELF copy while preserving .symtab."""
    candidates = [f"{arch}-linux-gnu-strip"]
    host = {"amd64": "x86_64", "arm64": "aarch64"}.get(platform.machine(), platform.machine())
    if host == arch:
        candidates.append("strip")
    candidates.append("llvm-strip")
    for tool in candidates:
        strip_bin = shutil.which(tool)
        if strip_bin:
            subprocess.run([strip_bin, "--strip-debug", str(binary)], check=True)
            return
    sys.exit(
        f"cannot strip debug info from {arch} binary {binary}: "
        f"tried {', '.join(candidates)}"
    )


def stage_payload(
    root: Path,
    binaries: dict[str, Path],
    arch: str,
    version: str,
    *,
    strip_binaries: bool = True,
) -> list[str]:
    root.mkdir(parents=True, exist_ok=True)
    installed_bins: list[str] = []
    for name, src in binaries.items():
        dst = root / name
        shutil.copy2(src, dst)
        if strip_binaries:
            strip_debug(dst, arch)
        dst.chmod(0o755)
        installed_bins.append(name)

    migrate = root / "zmmigrate"
    go_cmd = [
        "go",
        "build",
        "-mod=readonly",
        "-buildvcs=false",
        "-trimpath",
    ]
    if strip_binaries:
        go_cmd.append("-ldflags=-s -w")
    go_cmd.extend(["-o", str(migrate.resolve()), "./cmd/zmmigrate"])
    subprocess.run(
        go_cmd,
        cwd="bench",
        check=True,
        env=dict(
            os.environ,
            GOOS="linux",
            CGO_ENABLED="0",
            GOARCH="arm64" if arch == "aarch64" else "amd64",
        ),
    )
    migrate.chmod(0o755)
    installed_bins.append("zmmigrate")

    shutil.copytree("examples", root / "examples", ignore=shutil.ignore_patterns("._*", ".DS_Store", "__pycache__"))
    (root / "scripts").mkdir()
    for script in (
        "cluster-dev.sh",
        "cluster-dev-certs.sh",
        "cluster-probe.py",
        "tenant_dev.py",
        "cluster_upgrade.py",
        "install.sh",
    ):
        src_script = Path("scripts") / script
        if src_script.is_file():
            shutil.copy2(src_script, root / "scripts" / script)

    if Path("packaging/systemd").is_dir():
        shutil.copytree(
            "packaging/systemd",
            root / "packaging/systemd",
            ignore=shutil.ignore_patterns("._*", ".DS_Store"),
        )

    shutil.copy2("README.md", root / "README.md")
    if Path("LICENSE").is_file():
        shutil.copy2("LICENSE", root / "LICENSE")
    (root / "kernels").mkdir()
    shutil.copy2("kernels/intent.md", root / "kernels" / "intent.md")
    operator_docs(root)
    notices(root / "third-party", arch)

    bin_digests = {name: digest(root / name) for name in installed_bins}
    build = dict(
        product="ZeroMetrics",
        version=version,
        target=f"linux-{arch}",
        sha256=bin_digests["zerometrics"],
        zmmigrate_sha256=bin_digests["zmmigrate"],
        binaries=bin_digests,
        rust=output("rustc", "--version"),
        go=output("go", "version"),
        zero=output("zero", "version") if shutil.which("zero") else "disabled",
        prometheus="3.17.0",
        protoc=output("protoc", "--version"),
        stripped_debug=strip_binaries,
        inputs={
            p: digest(Path(p))
            for p in ("Cargo.lock", "proto/cluster/v1/cluster.proto", "bench/go.mod", "bench/go.sum")
        },
    )
    (root / "BUILD.json").write_text(json.dumps(build, indent=2) + "\n")
    with (root / "SHA256SUMS").open("w") as out:
        for file in sorted(root.rglob("*")):
            if file.is_file() and file != root / "SHA256SUMS":
                print(digest(file) + "  " + str(file.relative_to(root)), file=out)
    return installed_bins


def build_tar(root: Path, name: str, out_dir: Path, tmp: Path) -> Path:
    final = out_dir / (name + ".tar.gz")
    temp = tmp / final.name
    with tarfile.open(temp, "w:gz", compresslevel=6) as tar:
        tar.add(root, arcname=name)
    temp.replace(final)
    checksum = write_sha256_sidecar(final)
    print(checksum, final)
    return final


def build_deb(root: Path, installed_bins: list[str], arch: str, version: str, out_dir: Path, tmp: Path) -> Path:
    dpkg_deb = shutil.which("dpkg-deb") or "/usr/bin/dpkg-deb"
    if not Path(dpkg_deb).is_file():
        sys.exit("dpkg-deb is required to build .deb packages")
    deb_arch = {"aarch64": "arm64", "x86_64": "amd64"}[arch]
    final = out_dir / f"zerometrics_{version}_{deb_arch}.deb"
    stage = tmp / "deb-stage"
    (stage / "DEBIAN").mkdir(parents=True)
    (stage / "usr/bin").mkdir(parents=True)
    (stage / "etc/zerometrics").mkdir(parents=True)
    (stage / "etc/default").mkdir(parents=True)
    (stage / "lib/systemd/system").mkdir(parents=True)
    doc_dir = stage / "usr/share/doc/zerometrics"
    doc_dir.mkdir(parents=True)

    pkg_bins = [name for name in installed_bins if name not in ZEROMETRICS_PKG_EXCLUDED_BINS]
    for name in pkg_bins:
        dst = stage / "usr/bin" / name
        shutil.copy2(root / name, dst)
        dst.chmod(0o755)

    shutil.copyfile("packaging/systemd/zerometrics.yaml", stage / "etc/zerometrics/zerometrics.yaml")
    (stage / "etc/zerometrics/zerometrics.yaml").chmod(0o640)
    shutil.copyfile("packaging/systemd/zerometrics.env", stage / "etc/default/zerometrics")
    (stage / "etc/default/zerometrics").chmod(0o644)

    for unit in SYSTEMD_UNITS:
        dst = stage / "lib/systemd/system" / unit
        shutil.copyfile(Path("packaging/systemd") / unit, dst)
        dst.chmod(0o644)

    shutil.copyfile(root / "README.md", doc_dir / "README.md")
    if (root / "LICENSE").is_file():
        shutil.copyfile(root / "LICENSE", doc_dir / "LICENSE")
    shutil.copyfile(root / "BUILD.json", doc_dir / "BUILD.json")
    shutil.copytree(root / "examples", doc_dir / "examples")
    shutil.copytree(root / "docs", doc_dir / "docs")
    shutil.copytree(root / "third-party", doc_dir / "third-party")

    installed_bytes = sum(p.stat().st_size for p in stage.rglob("*") if p.is_file())
    installed_kib = max(1, (installed_bytes + 1023) // 1024)
    desc_lines = "\n ".join(DESCRIPTION.splitlines())
    control = (
        f"Package: zerometrics\n"
        f"Version: {version}\n"
        f"Section: database\n"
        f"Priority: optional\n"
        f"Architecture: {deb_arch}\n"
        f"Maintainer: {MAINTAINER}\n"
        f"Homepage: {REPO_URL}\n"
        f"Installed-Size: {installed_kib}\n"
        f"Depends: libc6 (>= 2.31)\n"
        f"Description: {SUMMARY}\n"
        f" {desc_lines}\n"
    )
    (stage / "DEBIAN/control").write_text(control)
    (stage / "DEBIAN/conffiles").write_text(
        "/etc/zerometrics/zerometrics.yaml\n/etc/default/zerometrics\n"
    )
    for script in ("postinst", "prerm", "postrm"):
        src = Path("packaging/deb") / script
        dst = stage / "DEBIAN" / script
        shutil.copyfile(src, dst)
        dst.chmod(0o755)

    temp = tmp / final.name
    subprocess.run([dpkg_deb, "--build", "--root-owner-group", str(stage), str(temp)], check=True)
    temp.replace(final)
    checksum = write_sha256_sidecar(final)
    print(checksum, final)
    return final


# --- Standards-compliant pure-Python RPM v4 builder ---

RPM_INT16_TYPE = 3
RPM_INT32_TYPE = 4
RPM_STRING_TYPE = 6
RPM_BIN_TYPE = 7
RPM_STRING_ARRAY_TYPE = 8
RPM_I18NSTRING_TYPE = 9

RPMFILE_CONFIG = 1 << 0
RPMFILE_DOC = 1 << 1
RPMFILE_NOREPLACE = 1 << 4

RPMSENSE_LESS = 1 << 1
RPMSENSE_EQUAL = 1 << 3
RPMSENSE_RPMLIB = 1 << 24

RPM_PREIN_SCRIPT = """getent group zerometrics >/dev/null 2>&1 || groupadd --system zerometrics
getent passwd zerometrics >/dev/null 2>&1 || useradd --system --gid zerometrics --home-dir /var/lib/zerometrics --no-create-home --shell /sbin/nologin --comment "ZeroMetrics daemon" zerometrics
exit 0
"""

RPM_POSTIN_SCRIPT = """install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zerometrics
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zerometrics/state
install -d -m 0750 -o zerometrics -g zerometrics /var/log/zerometrics
install -d -m 0750 -o root -g zerometrics /etc/zerometrics
install -d -m 0750 -o root -g zerometrics /etc/zerometrics/auth
if [ -f /etc/zerometrics/zerometrics.yaml ]; then
    chown root:zerometrics /etc/zerometrics/zerometrics.yaml
    chmod 0640 /etc/zerometrics/zerometrics.yaml
fi
if [ ! -f /etc/zerometrics/auth/issuer.key ]; then
    umask 027
    dd if=/dev/urandom of=/etc/zerometrics/auth/issuer.key bs=32 count=1 2>/dev/null
    chown root:zerometrics /etc/zerometrics/auth/issuer.key
    chmod 0640 /etc/zerometrics/auth/issuer.key
fi
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0
"""

RPM_PREUN_SCRIPT = """if [ "$1" -eq 0 ]; then
    if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        for svc in zerometrics zerometrics-storage zerometrics-insert zerometrics-select; do
            systemctl stop "${svc}.service" >/dev/null 2>&1 || true
            systemctl disable "${svc}.service" >/dev/null 2>&1 || true
        done
    fi
fi
exit 0
"""

RPM_POSTUN_SCRIPT = """if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0
"""

RPM_ZEROAGENT_PREIN_SCRIPT = """getent group zerometrics >/dev/null 2>&1 || groupadd --system zerometrics
getent passwd zerometrics >/dev/null 2>&1 || useradd --system --gid zerometrics --home-dir /var/lib/zeroagent --no-create-home --shell /sbin/nologin --comment "ZeroMetrics daemon" zerometrics
exit 0
"""

RPM_ZEROAGENT_POSTIN_SCRIPT = """install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zeroagent
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zeroagent/spool
install -d -m 0750 -o root -g zerometrics /etc/zeroagent
if [ -f /etc/zeroagent/zeroagent.yaml ]; then
    chown root:zerometrics /etc/zeroagent/zeroagent.yaml
    chmod 0640 /etc/zeroagent/zeroagent.yaml
fi
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0
"""

RPM_ZEROAGENT_PREUN_SCRIPT = """if [ "$1" -eq 0 ]; then
    if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        systemctl stop zeroagent.service >/dev/null 2>&1 || true
        systemctl disable zeroagent.service >/dev/null 2>&1 || true
    fi
fi
exit 0
"""

RPM_ZEROAGENT_POSTUN_SCRIPT = """if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0
"""


def _pack_rpm_header(tags: list[tuple[int, int, object]], region_tag: int) -> bytes:
    """Encode an RPM v4 header structure with an immutable region tag (62 or 63)."""
    sorted_tags = sorted(tags, key=lambda item: item[0])
    index_entries: list[tuple[int, int, int, int]] = []
    data = bytearray()

    def align(n: int) -> None:
        rem = len(data) % n
        if rem:
            data.extend(b"\x00" * (n - rem))

    for tag, typ, val in sorted_tags:
        if typ == RPM_INT16_TYPE:
            align(2)
            offset = len(data)
            vals = val if isinstance(val, (list, tuple)) else [val]
            for v in vals:
                data.extend(struct.pack(">H", int(v) & 0xFFFF))
            count = len(vals)
        elif typ == RPM_INT32_TYPE:
            align(4)
            offset = len(data)
            vals = val if isinstance(val, (list, tuple)) else [val]
            for v in vals:
                data.extend(struct.pack(">I", int(v) & 0xFFFFFFFF))
            count = len(vals)
        elif typ == RPM_STRING_TYPE:
            offset = len(data)
            data.extend(str(val).encode("utf-8") + b"\x00")
            count = 1
        elif typ == RPM_BIN_TYPE:
            offset = len(data)
            raw = bytes(val)
            data.extend(raw)
            count = len(raw)
        elif typ in (RPM_STRING_ARRAY_TYPE, RPM_I18NSTRING_TYPE):
            offset = len(data)
            vals = list(val)
            for s in vals:
                data.extend(str(s).encode("utf-8") + b"\x00")
            count = len(vals)
        else:
            raise ValueError(f"unsupported RPM tag type {typ}")
        index_entries.append((tag, typ, offset, count))

    nindex = len(index_entries) + 1
    region_offset = len(data)
    # Immutable region trailer points negatively to the start of the index.
    data.extend(struct.pack(">iiii", region_tag, RPM_BIN_TYPE, -(nindex * 16), 16))
    full_index = [(region_tag, RPM_BIN_TYPE, region_offset, 16)] + index_entries

    out = bytearray(b"\x8e\xad\xe8\x01\x00\x00\x00\x00")
    out.extend(struct.pack(">II", nindex, len(data)))
    for tag, typ, offset, count in full_index:
        out.extend(struct.pack(">IIII", tag, typ, offset, count))
    out.extend(data)
    return bytes(out)


class _HashingWriter:
    """Tee bytes written to an underlying stream while computing SHA-256 and byte count."""

    def __init__(self, stream):
        self.stream = stream
        self.hasher = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        self.stream.write(data)
        self.hasher.update(data)
        self.size += len(data)
        return len(data)


def _write_cpio_newc(entries: list[dict], out_stream) -> None:
    """Stream a deterministic SVR4 newc CPIO archive matching RPM payload conventions."""
    pos = 0

    def emit(chunk: bytes) -> None:
        nonlocal pos
        out_stream.write(chunk)
        pos += len(chunk)

    for entry in entries:
        name_bytes = ("." + entry["path"]).encode("utf-8") + b"\x00"
        size = entry["size"]
        mode = entry["mode"]
        nlink = 2 if stat.S_ISDIR(mode) else 1
        header = (
            f"070701"
            f"{entry['ino']:08x}"
            f"{mode:08x}"
            f"{0:08x}"
            f"{0:08x}"
            f"{nlink:08x}"
            f"{entry['mtime']:08x}"
            f"{size:08x}"
            f"{0:08x}"
            f"{0:08x}"
            f"{0:08x}"
            f"{0:08x}"
            f"{len(name_bytes):08x}"
            f"{0:08x}"
        ).encode("ascii")
        emit(header)
        emit(name_bytes)
        pad = (-pos) % 4
        if pad:
            emit(b"\x00" * pad)
        src = entry["src"]
        if src is not None and size > 0:
            written = 0
            with src.open("rb") as f:
                while True:
                    chunk = f.read(1 << 20)
                    if not chunk:
                        break
                    emit(chunk)
                    written += len(chunk)
            if written != size:
                raise RuntimeError(f"size changed while reading {src}: {written} != {size}")
            pad = (-pos) % 4
            if pad:
                emit(b"\x00" * pad)

    trailer_name = b"TRAILER!!!\x00"
    trailer = (
        f"070701"
        f"{0:08x}{0:08x}{0:08x}{0:08x}{1:08x}{0:08x}{0:08x}"
        f"{0:08x}{0:08x}{0:08x}{0:08x}{len(trailer_name):08x}{0:08x}"
    ).encode("ascii")
    emit(trailer)
    emit(trailer_name)
    pad = (-pos) % 4
    if pad:
        emit(b"\x00" * pad)


def build_rpm(
    root: Path,
    installed_bins: list[str],
    arch: str,
    version: str,
    release: str,
    out_dir: Path,
    tmp: Path,
) -> Path:
    final = out_dir / f"zerometrics-{version}-{release}.{arch}.rpm"
    now = int(time.time())
    entries: list[dict] = []

    def add_dir(dst_path: str, mode: int = 0o755, flags: int = 0) -> None:
        entries.append(
            dict(
                path=dst_path,
                mode=stat.S_IFDIR | mode,
                mtime=now,
                size=0,
                src=None,
                sha256="",
                flags=flags,
            )
        )

    def add_file(src: Path, dst_path: str, mode: int, flags: int = 0) -> None:
        st = src.stat()
        entries.append(
            dict(
                path=dst_path,
                mode=stat.S_IFREG | mode,
                mtime=int(st.st_mtime),
                size=st.st_size,
                src=src,
                sha256=digest(src),
                flags=flags,
            )
        )

    pkg_bins = [name for name in installed_bins if name not in ZEROMETRICS_PKG_EXCLUDED_BINS]
    for name in pkg_bins:
        add_file(root / name, f"/usr/bin/{name}", 0o755)

    add_dir("/etc/zerometrics", 0o750)
    add_file(
        Path("packaging/systemd/zerometrics.yaml"),
        "/etc/zerometrics/zerometrics.yaml",
        0o640,
        flags=RPMFILE_CONFIG | RPMFILE_NOREPLACE,
    )
    add_file(
        Path("packaging/systemd/zerometrics.env"),
        "/etc/default/zerometrics",
        0o644,
        flags=RPMFILE_CONFIG | RPMFILE_NOREPLACE,
    )

    for unit in SYSTEMD_UNITS:
        add_file(Path("packaging/systemd") / unit, f"/usr/lib/systemd/system/{unit}", 0o644)

    add_dir("/usr/share/doc/zerometrics", 0o755)
    add_file(root / "README.md", "/usr/share/doc/zerometrics/README.md", 0o644, flags=RPMFILE_DOC)
    if (root / "LICENSE").is_file():
        add_file(root / "LICENSE", "/usr/share/doc/zerometrics/LICENSE", 0o644, flags=RPMFILE_DOC)
    add_file(root / "BUILD.json", "/usr/share/doc/zerometrics/BUILD.json", 0o644, flags=RPMFILE_DOC)
    for sub in ("examples", "docs", "third-party"):
        base_src = root / sub
        add_dir(f"/usr/share/doc/zerometrics/{sub}", 0o755)
        for p in sorted(base_src.rglob("*")):
            rel = p.relative_to(root).as_posix()
            dst = f"/usr/share/doc/zerometrics/{rel}"
            if p.is_dir():
                add_dir(dst, 0o755)
            elif p.is_file():
                add_file(p, dst, 0o644, flags=RPMFILE_DOC)

    entries.sort(key=lambda e: e["path"])
    for idx, entry in enumerate(entries, start=1):
        entry["ino"] = idx

    payload_path = tmp / "rpm-payload.cpio.gz"
    with payload_path.open("wb") as raw_gz:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_gz, compresslevel=6, mtime=0) as gz:
            tee = _HashingWriter(gz)
            _write_cpio_newc(entries, tee)
    cpio_size = tee.size
    cpio_sha256 = tee.hasher.hexdigest()
    payload_gz_size = payload_path.stat().st_size
    payload_gz_sha256 = digest(payload_path)

    dirnames_list: list[str] = []
    dirname_idx_map: dict[str, int] = {}
    dirindexes: list[int] = []
    basenames: list[str] = []
    for e in entries:
        parent, base = e["path"].rsplit("/", 1)
        dname = (parent + "/") if parent else "/"
        if dname not in dirname_idx_map:
            dirname_idx_map[dname] = len(dirnames_list)
            dirnames_list.append(dname)
        dirindexes.append(dirname_idx_map[dname])
        basenames.append(base)

    total_size = sum(e["size"] for e in entries)
    arch_isa = "aarch-64" if arch == "aarch64" else "x86-64"
    evr = f"{version}-{release}"
    req_names = [
        "/bin/sh",
        "rpmlib(CompressedFileNames)",
        "rpmlib(FileDigests)",
        "rpmlib(PayloadFilesHavePrefix)",
    ]
    req_flags = [
        0,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
    ]
    req_vers = ["", "3.0.4-1", "4.6.0-1", "4.0-1"]

    nfiles = len(entries)
    main_tags = [
        (100, RPM_STRING_ARRAY_TYPE, ["C"]),
        (1000, RPM_STRING_TYPE, "zerometrics"),
        (1001, RPM_STRING_TYPE, version),
        (1002, RPM_STRING_TYPE, release),
        (1004, RPM_I18NSTRING_TYPE, [SUMMARY]),
        (1005, RPM_I18NSTRING_TYPE, [DESCRIPTION]),
        (1006, RPM_INT32_TYPE, now),
        (1007, RPM_STRING_TYPE, platform.node() or "zerometrics-builder"),
        (1009, RPM_INT32_TYPE, total_size),
        (1014, RPM_STRING_TYPE, "Apache-2.0"),
        (1015, RPM_STRING_TYPE, MAINTAINER),
        (1016, RPM_I18NSTRING_TYPE, ["Applications/Databases"]),
        (1020, RPM_STRING_TYPE, REPO_URL),
        (1021, RPM_STRING_TYPE, "linux"),
        (1022, RPM_STRING_TYPE, arch),
        (1023, RPM_STRING_TYPE, RPM_PREIN_SCRIPT),
        (1024, RPM_STRING_TYPE, RPM_POSTIN_SCRIPT),
        (1025, RPM_STRING_TYPE, RPM_PREUN_SCRIPT),
        (1026, RPM_STRING_TYPE, RPM_POSTUN_SCRIPT),
        (1028, RPM_INT32_TYPE, [e["size"] for e in entries]),
        (1030, RPM_INT16_TYPE, [e["mode"] for e in entries]),
        (1033, RPM_INT16_TYPE, [0] * nfiles),
        (1034, RPM_INT32_TYPE, [e["mtime"] for e in entries]),
        (1035, RPM_STRING_ARRAY_TYPE, [e["sha256"] for e in entries]),
        (1036, RPM_STRING_ARRAY_TYPE, [""] * nfiles),
        (1037, RPM_INT32_TYPE, [e["flags"] for e in entries]),
        (1039, RPM_STRING_ARRAY_TYPE, ["root"] * nfiles),
        (1040, RPM_STRING_ARRAY_TYPE, ["root"] * nfiles),
        (1044, RPM_STRING_TYPE, f"zerometrics-{version}-{release}.src.rpm"),
        (1045, RPM_INT32_TYPE, [0xFFFFFFFF] * nfiles),
        (1047, RPM_STRING_ARRAY_TYPE, ["zerometrics", f"zerometrics({arch_isa})"]),
        (1048, RPM_INT32_TYPE, req_flags),
        (1049, RPM_STRING_ARRAY_TYPE, req_names),
        (1050, RPM_STRING_ARRAY_TYPE, req_vers),
        (1064, RPM_STRING_TYPE, "4.18.0"),
        (1085, RPM_STRING_TYPE, "/bin/sh"),
        (1086, RPM_STRING_TYPE, "/bin/sh"),
        (1087, RPM_STRING_TYPE, "/bin/sh"),
        (1088, RPM_STRING_TYPE, "/bin/sh"),
        (1095, RPM_INT32_TYPE, [1] * nfiles),
        (1096, RPM_INT32_TYPE, [e["ino"] for e in entries]),
        (1097, RPM_STRING_ARRAY_TYPE, [""] * nfiles),
        (1112, RPM_INT32_TYPE, [RPMSENSE_EQUAL, RPMSENSE_EQUAL]),
        (1113, RPM_STRING_ARRAY_TYPE, [evr, evr]),
        (1116, RPM_INT32_TYPE, dirindexes),
        (1117, RPM_STRING_ARRAY_TYPE, basenames),
        (1118, RPM_STRING_ARRAY_TYPE, dirnames_list),
        (1124, RPM_STRING_TYPE, "cpio"),
        (1125, RPM_STRING_TYPE, "gzip"),
        (1126, RPM_STRING_TYPE, "6"),
        (5011, RPM_INT32_TYPE, 8),  # PGPHASHALGO_SHA256
        (5092, RPM_STRING_ARRAY_TYPE, [payload_gz_sha256]),
        (5097, RPM_STRING_ARRAY_TYPE, [cpio_sha256]),
    ]
    main_header = _pack_rpm_header(main_tags, region_tag=63)

    md5 = hashlib.md5(main_header)
    with payload_path.open("rb") as pf:
        while True:
            chunk = pf.read(1 << 20)
            if not chunk:
                break
            md5.update(chunk)

    sig_tags = [
        (269, RPM_STRING_TYPE, hashlib.sha1(main_header).hexdigest()),
        (273, RPM_STRING_TYPE, hashlib.sha256(main_header).hexdigest()),
        (1000, RPM_INT32_TYPE, len(main_header) + payload_gz_size),
        (1004, RPM_BIN_TYPE, md5.digest()),
        (1007, RPM_INT32_TYPE, cpio_size),
    ]
    sig_header = _pack_rpm_header(sig_tags, region_tag=62)
    sig_pad = (-len(sig_header)) % 8
    sig_header += b"\x00" * sig_pad

    rpm_name = f"zerometrics-{version}-{release}".encode("ascii")[:65].ljust(66, b"\x00")
    archnum = 19 if arch == "aarch64" else 1
    lead = struct.pack(">4sBBHH66sHH16s", b"\xed\xab\xee\xdb", 3, 0, 0, archnum, rpm_name, 1, 5, b"\x00" * 16)
    assert len(lead) == 96

    temp = tmp / final.name
    with temp.open("wb") as f:
        f.write(lead)
        f.write(sig_header)
        f.write(main_header)
        with payload_path.open("rb") as pf:
            shutil.copyfileobj(pf, f, length=1 << 20)
    temp.replace(final)
    checksum = write_sha256_sidecar(final)
    print(checksum, final)
    return final


def stage_zeroagent_payload(
    root: Path,
    binary: Path,
    arch: str,
    version: str,
    *,
    strip_binaries: bool = True,
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    dst = root / "zeroagent"
    shutil.copy2(binary, dst)
    if strip_binaries:
        strip_debug(dst, arch)
    dst.chmod(0o755)

    systemd_dst = root / "packaging/systemd"
    systemd_dst.mkdir(parents=True, exist_ok=True)
    for fname in ("zeroagent.service", "zeroagent.yaml", "zeroagent.env"):
        src_file = Path("packaging/systemd") / fname
        if src_file.is_file():
            shutil.copy2(src_file, systemd_dst / fname)

    if Path("scripts/install.sh").is_file():
        (root / "scripts").mkdir(exist_ok=True)
        shutil.copy2("scripts/install.sh", root / "scripts/install.sh")

    if Path("LICENSE").is_file():
        shutil.copy2("LICENSE", root / "LICENSE")
    for rel_doc in ("docs/zeroagent.md", "docs/en/zeroagent.md"):
        src_doc = Path(rel_doc)
        if src_doc.is_file():
            dst_doc = root / rel_doc
            dst_doc.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_doc, dst_doc)

    notices(root / "third-party", arch, include_go=False)

    bin_digest = digest(dst)
    build = dict(
        product="ZeroAgent",
        version=version,
        target=f"linux-{arch}",
        sha256=bin_digest,
        binaries={"zeroagent": bin_digest},
        rust=output("rustc", "--version"),
        zero=output("zero", "version") if shutil.which("zero") else "disabled",
        stripped_debug=strip_binaries,
        inputs={"Cargo.lock": digest(Path("Cargo.lock"))},
    )
    (root / "BUILD.json").write_text(json.dumps(build, indent=2) + "\n")
    with (root / "SHA256SUMS").open("w") as out:
        for file in sorted(root.rglob("*")):
            if file.is_file() and file != root / "SHA256SUMS":
                print(digest(file) + "  " + str(file.relative_to(root)), file=out)


def build_zeroagent_deb(root: Path, arch: str, version: str, out_dir: Path, tmp: Path) -> Path:
    dpkg_deb = shutil.which("dpkg-deb") or "/usr/bin/dpkg-deb"
    if not Path(dpkg_deb).is_file():
        sys.exit("dpkg-deb is required to build .deb packages")
    deb_arch = {"aarch64": "arm64", "x86_64": "amd64"}[arch]
    final = out_dir / f"zeroagent_{version}_{deb_arch}.deb"
    stage = tmp / "deb-zeroagent-stage"
    (stage / "DEBIAN").mkdir(parents=True)
    (stage / "usr/bin").mkdir(parents=True)
    (stage / "etc/zeroagent").mkdir(parents=True)
    (stage / "etc/default").mkdir(parents=True)
    (stage / "var/lib/zeroagent/spool").mkdir(parents=True)
    (stage / "lib/systemd/system").mkdir(parents=True)
    doc_dir = stage / "usr/share/doc/zeroagent"
    doc_dir.mkdir(parents=True)

    dst_bin = stage / "usr/bin/zeroagent"
    shutil.copy2(root / "zeroagent", dst_bin)
    dst_bin.chmod(0o755)

    shutil.copyfile("packaging/systemd/zeroagent.yaml", stage / "etc/zeroagent/zeroagent.yaml")
    (stage / "etc/zeroagent/zeroagent.yaml").chmod(0o640)
    shutil.copyfile("packaging/systemd/zeroagent.env", stage / "etc/default/zeroagent")
    (stage / "etc/default/zeroagent").chmod(0o644)

    dst_unit = stage / "lib/systemd/system/zeroagent.service"
    shutil.copyfile("packaging/systemd/zeroagent.service", dst_unit)
    dst_unit.chmod(0o644)

    shutil.copyfile(root / "BUILD.json", doc_dir / "BUILD.json")
    if (root / "LICENSE").is_file():
        shutil.copyfile(root / "LICENSE", doc_dir / "LICENSE")
    if (root / "docs/zeroagent.md").is_file():
        shutil.copyfile(root / "docs/zeroagent.md", doc_dir / "zeroagent.md")
    if (root / "docs/en/zeroagent.md").is_file():
        shutil.copyfile(root / "docs/en/zeroagent.md", doc_dir / "zeroagent-en.md")
    shutil.copytree(root / "third-party", doc_dir / "third-party")

    installed_bytes = sum(p.stat().st_size for p in stage.rglob("*") if p.is_file())
    installed_kib = max(1, (installed_bytes + 1023) // 1024)
    desc_lines = "\n ".join(ZEROAGENT_DESCRIPTION.splitlines())
    control = (
        f"Package: zeroagent\n"
        f"Version: {version}\n"
        f"Section: utils\n"
        f"Priority: optional\n"
        f"Architecture: {deb_arch}\n"
        f"Maintainer: {MAINTAINER}\n"
        f"Homepage: {REPO_URL}\n"
        f"Installed-Size: {installed_kib}\n"
        f"Depends: libc6 (>= 2.31)\n"
        f"Description: {ZEROAGENT_SUMMARY}\n"
        f" {desc_lines}\n"
    )
    (stage / "DEBIAN/control").write_text(control)
    (stage / "DEBIAN/conffiles").write_text(
        "/etc/zeroagent/zeroagent.yaml\n/etc/default/zeroagent\n"
    )
    for script in ("postinst", "prerm", "postrm"):
        src = Path("packaging/deb") / f"zeroagent-{script}"
        dst = stage / "DEBIAN" / script
        shutil.copyfile(src, dst)
        dst.chmod(0o755)

    temp = tmp / final.name
    subprocess.run([dpkg_deb, "--build", "--root-owner-group", str(stage), str(temp)], check=True)
    temp.replace(final)
    checksum = write_sha256_sidecar(final)
    print(checksum, final)
    return final


def build_zeroagent_rpm(
    root: Path,
    arch: str,
    version: str,
    release: str,
    out_dir: Path,
    tmp: Path,
) -> Path:
    final = out_dir / f"zeroagent-{version}-{release}.{arch}.rpm"
    now = int(time.time())
    entries: list[dict] = []

    def add_dir(dst_path: str, mode: int = 0o755, flags: int = 0) -> None:
        entries.append(
            dict(
                path=dst_path,
                mode=stat.S_IFDIR | mode,
                mtime=now,
                size=0,
                src=None,
                sha256="",
                flags=flags,
            )
        )

    def add_file(src: Path, dst_path: str, mode: int, flags: int = 0) -> None:
        st = src.stat()
        entries.append(
            dict(
                path=dst_path,
                mode=stat.S_IFREG | mode,
                mtime=int(st.st_mtime),
                size=st.st_size,
                src=src,
                sha256=digest(src),
                flags=flags,
            )
        )

    add_file(root / "zeroagent", "/usr/bin/zeroagent", 0o755)
    add_dir("/etc/zeroagent", 0o750)
    add_dir("/var/lib/zeroagent", 0o750)
    add_dir("/var/lib/zeroagent/spool", 0o750)
    add_file(
        Path("packaging/systemd/zeroagent.yaml"),
        "/etc/zeroagent/zeroagent.yaml",
        0o640,
        flags=RPMFILE_CONFIG | RPMFILE_NOREPLACE,
    )
    add_file(
        Path("packaging/systemd/zeroagent.env"),
        "/etc/default/zeroagent",
        0o644,
        flags=RPMFILE_CONFIG | RPMFILE_NOREPLACE,
    )
    add_file(
        Path("packaging/systemd/zeroagent.service"),
        "/usr/lib/systemd/system/zeroagent.service",
        0o644,
    )

    add_dir("/usr/share/doc/zeroagent", 0o755)
    add_file(root / "BUILD.json", "/usr/share/doc/zeroagent/BUILD.json", 0o644, flags=RPMFILE_DOC)
    if (root / "LICENSE").is_file():
        add_file(root / "LICENSE", "/usr/share/doc/zeroagent/LICENSE", 0o644, flags=RPMFILE_DOC)
    if (root / "docs/zeroagent.md").is_file():
        add_file(
            root / "docs/zeroagent.md",
            "/usr/share/doc/zeroagent/zeroagent.md",
            0o644,
            flags=RPMFILE_DOC,
        )
    if (root / "docs/en/zeroagent.md").is_file():
        add_file(
            root / "docs/en/zeroagent.md",
            "/usr/share/doc/zeroagent/zeroagent-en.md",
            0o644,
            flags=RPMFILE_DOC,
        )
    tp_src = root / "third-party"
    add_dir("/usr/share/doc/zeroagent/third-party", 0o755)
    for p in sorted(tp_src.rglob("*")):
        rel = p.relative_to(root).as_posix()
        dst = f"/usr/share/doc/zeroagent/{rel}"
        if p.is_dir():
            add_dir(dst, 0o755)
        elif p.is_file():
            add_file(p, dst, 0o644, flags=RPMFILE_DOC)

    entries.sort(key=lambda e: e["path"])
    for idx, entry in enumerate(entries, start=1):
        entry["ino"] = idx

    payload_path = tmp / "rpm-zeroagent-payload.cpio.gz"
    with payload_path.open("wb") as raw_gz:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_gz, compresslevel=6, mtime=0) as gz:
            tee = _HashingWriter(gz)
            _write_cpio_newc(entries, tee)
    cpio_size = tee.size
    cpio_sha256 = tee.hasher.hexdigest()
    payload_gz_size = payload_path.stat().st_size
    payload_gz_sha256 = digest(payload_path)

    dirnames_list: list[str] = []
    dirname_idx_map: dict[str, int] = {}
    dirindexes: list[int] = []
    basenames: list[str] = []
    for e in entries:
        parent, base = e["path"].rsplit("/", 1)
        dname = (parent + "/") if parent else "/"
        if dname not in dirname_idx_map:
            dirname_idx_map[dname] = len(dirnames_list)
            dirnames_list.append(dname)
        dirindexes.append(dirname_idx_map[dname])
        basenames.append(base)

    total_size = sum(e["size"] for e in entries)
    arch_isa = "aarch-64" if arch == "aarch64" else "x86-64"
    evr = f"{version}-{release}"
    req_names = [
        "/bin/sh",
        "rpmlib(CompressedFileNames)",
        "rpmlib(FileDigests)",
        "rpmlib(PayloadFilesHavePrefix)",
    ]
    req_flags = [
        0,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
        RPMSENSE_RPMLIB | RPMSENSE_LESS | RPMSENSE_EQUAL,
    ]
    req_vers = ["", "3.0.4-1", "4.6.0-1", "4.0-1"]

    nfiles = len(entries)
    main_tags = [
        (100, RPM_STRING_ARRAY_TYPE, ["C"]),
        (1000, RPM_STRING_TYPE, "zeroagent"),
        (1001, RPM_STRING_TYPE, version),
        (1002, RPM_STRING_TYPE, release),
        (1004, RPM_I18NSTRING_TYPE, [ZEROAGENT_SUMMARY]),
        (1005, RPM_I18NSTRING_TYPE, [ZEROAGENT_DESCRIPTION]),
        (1006, RPM_INT32_TYPE, now),
        (1007, RPM_STRING_TYPE, platform.node() or "zerometrics-builder"),
        (1009, RPM_INT32_TYPE, total_size),
        (1014, RPM_STRING_TYPE, "Apache-2.0"),
        (1015, RPM_STRING_TYPE, MAINTAINER),
        (1016, RPM_I18NSTRING_TYPE, ["Applications/System"]),
        (1020, RPM_STRING_TYPE, REPO_URL),
        (1021, RPM_STRING_TYPE, "linux"),
        (1022, RPM_STRING_TYPE, arch),
        (1023, RPM_STRING_TYPE, RPM_ZEROAGENT_PREIN_SCRIPT),
        (1024, RPM_STRING_TYPE, RPM_ZEROAGENT_POSTIN_SCRIPT),
        (1025, RPM_STRING_TYPE, RPM_ZEROAGENT_PREUN_SCRIPT),
        (1026, RPM_STRING_TYPE, RPM_ZEROAGENT_POSTUN_SCRIPT),
        (1028, RPM_INT32_TYPE, [e["size"] for e in entries]),
        (1030, RPM_INT16_TYPE, [e["mode"] for e in entries]),
        (1033, RPM_INT16_TYPE, [0] * nfiles),
        (1034, RPM_INT32_TYPE, [e["mtime"] for e in entries]),
        (1035, RPM_STRING_ARRAY_TYPE, [e["sha256"] for e in entries]),
        (1036, RPM_STRING_ARRAY_TYPE, [""] * nfiles),
        (1037, RPM_INT32_TYPE, [e["flags"] for e in entries]),
        (1039, RPM_STRING_ARRAY_TYPE, ["root"] * nfiles),
        (1040, RPM_STRING_ARRAY_TYPE, ["root"] * nfiles),
        (1044, RPM_STRING_TYPE, f"zeroagent-{version}-{release}.src.rpm"),
        (1045, RPM_INT32_TYPE, [0xFFFFFFFF] * nfiles),
        (1047, RPM_STRING_ARRAY_TYPE, ["zeroagent", f"zeroagent({arch_isa})"]),
        (1048, RPM_INT32_TYPE, req_flags),
        (1049, RPM_STRING_ARRAY_TYPE, req_names),
        (1050, RPM_STRING_ARRAY_TYPE, req_vers),
        (1064, RPM_STRING_TYPE, "4.18.0"),
        (1085, RPM_STRING_TYPE, "/bin/sh"),
        (1086, RPM_STRING_TYPE, "/bin/sh"),
        (1087, RPM_STRING_TYPE, "/bin/sh"),
        (1088, RPM_STRING_TYPE, "/bin/sh"),
        (1095, RPM_INT32_TYPE, [1] * nfiles),
        (1096, RPM_INT32_TYPE, [e["ino"] for e in entries]),
        (1097, RPM_STRING_ARRAY_TYPE, [""] * nfiles),
        (1112, RPM_INT32_TYPE, [RPMSENSE_EQUAL, RPMSENSE_EQUAL]),
        (1113, RPM_STRING_ARRAY_TYPE, [evr, evr]),
        (1116, RPM_INT32_TYPE, dirindexes),
        (1117, RPM_STRING_ARRAY_TYPE, basenames),
        (1118, RPM_STRING_ARRAY_TYPE, dirnames_list),
        (1124, RPM_STRING_TYPE, "cpio"),
        (1125, RPM_STRING_TYPE, "gzip"),
        (1126, RPM_STRING_TYPE, "6"),
        (5011, RPM_INT32_TYPE, 8),  # PGPHASHALGO_SHA256
        (5092, RPM_STRING_ARRAY_TYPE, [payload_gz_sha256]),
        (5097, RPM_STRING_ARRAY_TYPE, [cpio_sha256]),
    ]
    main_header = _pack_rpm_header(main_tags, region_tag=63)

    md5 = hashlib.md5(main_header)
    with payload_path.open("rb") as pf:
        while True:
            chunk = pf.read(1 << 20)
            if not chunk:
                break
            md5.update(chunk)

    sig_tags = [
        (269, RPM_STRING_TYPE, hashlib.sha1(main_header).hexdigest()),
        (273, RPM_STRING_TYPE, hashlib.sha256(main_header).hexdigest()),
        (1000, RPM_INT32_TYPE, len(main_header) + payload_gz_size),
        (1004, RPM_BIN_TYPE, md5.digest()),
        (1007, RPM_INT32_TYPE, cpio_size),
    ]
    sig_header = _pack_rpm_header(sig_tags, region_tag=62)
    sig_pad = (-len(sig_header)) % 8
    sig_header += b"\x00" * sig_pad

    rpm_name = f"zeroagent-{version}-{release}".encode("ascii")[:65].ljust(66, b"\x00")
    archnum = 19 if arch == "aarch64" else 1
    lead = struct.pack(">4sBBHH66sHH16s", b"\xed\xab\xee\xdb", 3, 0, 0, archnum, rpm_name, 1, 5, b"\x00" * 16)
    assert len(lead) == 96

    temp = tmp / final.name
    with temp.open("wb") as f:
        f.write(lead)
        f.write(sig_header)
        f.write(main_header)
        with payload_path.open("rb") as pf:
            shutil.copyfileobj(pf, f, length=1 << 20)
    temp.replace(final)
    checksum = write_sha256_sidecar(final)
    print(checksum, final)
    return final


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        type=Path,
        required=True,
        help="Path to built zerometrics binary (or zeroagent binary when --component zeroagent)",
    )
    parser.add_argument(
        "--zeroagent-binary",
        type=Path,
        default=None,
        help="Optional explicit path to built zeroagent binary (defaults to sibling of --binary)",
    )
    parser.add_argument("--out", type=Path, required=True, help="Output directory for packages")
    parser.add_argument(
        "--component",
        choices=("all", "zerometrics", "zeroagent"),
        default="all",
        help="Which packages to emit (default: all, emitting standalone zeroagent packages when binary is present)",
    )
    parser.add_argument(
        "--format",
        choices=("tar", "deb", "rpm", "all"),
        default="tar",
        help="Package format to emit (default: tar)",
    )
    parser.add_argument("--release", default="1", help="RPM package release number (default: 1)")
    parser.add_argument(
        "--no-strip",
        action="store_true",
        help="Keep DWARF debug info in staged release binaries (default: strip debug info on staged copies)",
    )
    a = parser.parse_args()

    if sys.platform != "linux":
        sys.exit("Run on Linux (OrbStack Linux locally)")

    arch = elf_arch(a.binary)
    version = tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]

    zeroagent_bin: Path | None = a.zeroagent_binary
    if zeroagent_bin is None:
        if a.component == "zeroagent" and a.binary.name == "zeroagent":
            zeroagent_bin = a.binary
        else:
            cand = a.binary.parent / "zeroagent"
            if cand.is_file():
                zeroagent_bin = cand

    if zeroagent_bin is not None:
        za_arch = elf_arch(zeroagent_bin)
        if za_arch != arch:
            sys.exit(f"architecture mismatch for {zeroagent_bin}: expected {arch}, got {za_arch}")
    elif a.component == "zeroagent":
        sys.exit("zeroagent binary not found; pass --zeroagent-binary or build --bin zeroagent")

    a.out.mkdir(parents=True, exist_ok=True)
    formats = ("tar", "deb", "rpm") if a.format == "all" else (a.format,)

    with tempfile.TemporaryDirectory(dir=a.out, prefix=".package-") as tmp_str:
        tmp = Path(tmp_str)
        if a.component in ("all", "zerometrics"):
            name = f"zerometrics-{version}-linux-{arch}"
            binaries = discover_binaries(a.binary, arch)
            if zeroagent_bin is not None and "zeroagent" not in binaries:
                binaries["zeroagent"] = zeroagent_bin
            root = tmp / name
            installed_bins = stage_payload(
                root, binaries, arch, version, strip_binaries=not a.no_strip
            )
            if "tar" in formats:
                build_tar(root, name, a.out, tmp)
            if "deb" in formats:
                build_deb(root, installed_bins, arch, version, a.out, tmp)
            if "rpm" in formats:
                build_rpm(root, installed_bins, arch, version, a.release, a.out, tmp)

        if a.component in ("all", "zeroagent") and zeroagent_bin is not None:
            za_name = f"zeroagent-{version}-linux-{arch}"
            za_root = tmp / za_name
            stage_zeroagent_payload(
                za_root, zeroagent_bin, arch, version, strip_binaries=not a.no_strip
            )
            if "tar" in formats:
                build_tar(za_root, za_name, a.out, tmp)
            if "deb" in formats:
                build_zeroagent_deb(za_root, arch, version, a.out, tmp)
            if "rpm" in formats:
                build_zeroagent_rpm(za_root, arch, version, a.release, a.out, tmp)


if __name__ == "__main__":
    main()
