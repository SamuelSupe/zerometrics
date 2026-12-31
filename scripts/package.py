#!/usr/bin/env python3
"""Package a Linux executable, operator examples, build provenance and dependency notices."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib

def output(*args,**kw):
    return subprocess.check_output(args,text=True,**kw).strip()

def digest(file):
    with file.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()

def copies(src,dest):
    paths=[f for f in src.iterdir() if f.is_file() and f.name.upper().startswith(("LICENSE","NOTICE","COPYING","COPYRIGHT","UNLICENSE"))]
    if not paths:return False
    dest.mkdir(parents=True,exist_ok=True)
    for f in paths:shutil.copyfile(f,dest/f.name)
    return True

def operator_docs(root):
    shutil.copytree("docs",root/"docs",ignore=shutil.ignore_patterns("evidence","__pycache__"))
    # Older design notes refer to files shipped only in the source archive.
    source = re.compile(r"\[([^\]\n]+)\]\(\.\./((?:src|tests|bench|promql)/[^)\s]+)\)")
    for page in (root/"docs").rglob("*.md"):
        text, count = source.subn(r"\1（源码 `\2`）",page.read_text())
        if count:
            page.write_text(text)

def notices(base,arch):
    rust=Path(output("rustc","--print","sysroot"))/"share/doc/rust"
    rust_dest=base/"rust"
    shutil.copytree(rust/"licenses",rust_dest/"licenses")
    shutil.copyfile(rust/"COPYRIGHT-library.html",rust_dest/"COPYRIGHT-library.html")
    metadata=json.loads(output("cargo","metadata","--locked","--offline","--filter-platform",
                               f"{arch}-unknown-linux-gnu","--format-version=1"))
    registry=[p for p in metadata["packages"] if p["source"]]
    by_name={p["name"]:Path(p["manifest_path"]).parent for p in registry}
    with (rust_dest/"packages.tsv").open("w") as index:
        print("Package\tVersion\tLicense\tSource",file=index)
        for p in sorted(registry,key=lambda x:x["name"]):
            name=p["name"]
            print(name,p["version"],p["license"],p.get("repository",""),sep="\t",file=index)
            src=Path(p["manifest_path"]).parent
            dest=rust_dest/f'{name}-{p["version"]}'
            if copies(src,dest):continue
            if name in ("tonic-prost","tonic-prost-build") and copies(by_name["tonic"],dest):continue
            # The published fxhash 0.2.1 crate keeps its dual-license notice
            # in lib.rs. Retain the attribution and include the Apache text.
            if name=="fxhash" and p["license"]=="Apache-2.0/MIT":
                notice=(src/"lib.rs").read_text().split("//!",1)[0].strip()
                if "Licensed under the Apache License" not in notice:raise ValueError("missing fxhash notice")
                dest.mkdir()
                (dest/"NOTICE").write_text(notice+"\n")
                shutil.copyfile(rust/"licenses/Apache-2.0.txt",dest/"LICENSE")
            elif p["license"]=="Apache-2.0":
                dest.mkdir()
                shutil.copyfile(rust/"licenses/Apache-2.0.txt",dest/"LICENSE")
            else:raise ValueError("missing license: "+name)
    goroot=Path(output("go","env","GOROOT"))
    copies(goroot,base/"go/runtime")
    env=dict(os.environ,GOARCH="arm64" if arch=="aarch64" else "amd64",GOOS="linux",CGO_ENABLED="1")
    def dependencies(cwd, target, cgo):
        return output("go","list","-mod=readonly","-deps","-f",
        "{{if .Module}}{{if not .Module.Main}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}{{end}}",
            target,cwd=cwd,env=dict(env,CGO_ENABLED=cgo)).splitlines()
    modules=dependencies("bench", "./cmd/zmmigrate", "0")
    for line in sorted(set(modules)):
        if not line:continue
        module,version,path=line.split(" ",2)
        if not copies(Path(path),base/"go"/(module+"@"+version)):
            raise ValueError("missing license: "+module)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",type=Path,required=True)
    parser.add_argument("--out",type=Path,required=True)
    a=parser.parse_args()
    if "orbstack" not in os.uname().release.lower():sys.exit("Run in OrbStack Linux")
    with a.binary.open("rb") as f:header=f.read(20)
    if header[:6]!=b"\x7fELF\x02\x01":sys.exit("expected little-endian ELF64")
    arch={183:"aarch64",62:"x86_64"}[int.from_bytes(header[18:20],"little")]
    version=tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
    name=f"zerometrics-{version}-linux-{arch}"
    a.out.mkdir(parents=True,exist_ok=True)
    final=a.out/(name+".tar.gz")
    with tempfile.TemporaryDirectory(dir=a.out,prefix=".package-") as tmp:
        root=Path(tmp)/name
        root.mkdir()
        shutil.copy2(a.binary,root/"zerometrics")
        migrate=root/"zmmigrate"
        subprocess.run(["go","build","-mod=readonly","-buildvcs=false","-trimpath",
                        "-o",str(migrate.resolve()),"./cmd/zmmigrate"],cwd="bench",check=True,
                       env=dict(os.environ,GOOS="linux",CGO_ENABLED="0",
                                GOARCH="arm64" if arch=="aarch64" else "amd64"))
        shutil.copytree("examples",root/"examples")
        (root/"scripts").mkdir()
        for script in ("cluster-dev.sh","cluster-dev-certs.sh","cluster-probe.py","tenant_dev.py","cluster_upgrade.py"):
            shutil.copy2(Path("scripts")/script,root/"scripts"/script)
        shutil.copy2("README.md",root/"README.md")
        (root/"kernels").mkdir()
        shutil.copy2("kernels/intent.md",root/"kernels"/"intent.md")
        operator_docs(root)
        notices(root/"third-party",arch)
        build=dict(product="ZeroMetrics",version=version,target=f"linux-{arch}",sha256=digest(a.binary),zmmigrate_sha256=digest(migrate),
                   rust=output("rustc","--version"),go=output("go","version"),zero=output("zero","version"),
                   prometheus="3.17.0",protoc=output("protoc","--version"),
                   inputs={p:digest(Path(p)) for p in ("Cargo.lock","proto/cluster/v1/cluster.proto","bench/go.mod","bench/go.sum")})
        (root/"BUILD.json").write_text(json.dumps(build,indent=2)+"\n")
        with (root/"SHA256SUMS").open("w") as out:
            for file in sorted(root.rglob("*")):
                if file.is_file() and file!=root/"SHA256SUMS":print(digest(file)+"  "+str(file.relative_to(root)),file=out)
        temp=Path(tmp)/final.name
        with tarfile.open(temp,"w:gz",compresslevel=6) as tar:tar.add(root,arcname=name)
        temp.replace(final)
    checksum=digest(final)
    final.with_name(final.name+".sha256").write_text(checksum+"  "+final.name+"\n")
    print(checksum,final)
if __name__=="__main__":main()
