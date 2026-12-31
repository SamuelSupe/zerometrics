#!/usr/bin/env python3
"""Install pinned tools in a private OrbStack cache without modifying system paths."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

TOOLS={
    "zero":("vercel-labs/zerolang","0.18.2","zero-linux-{zero_arch}",
            "6abdebd769530d73e44a60bc43b7a3b20fb0a272e3a51cb3639efa083802ba8b",
            "adcc07325ce762a45d3f6f5f8b1c156a964884b7fab65f35f2f23bef5dfc4f84"),
    "prometheus":("prometheus/prometheus","3.17.0","prometheus-3.17.0.linux-{arch}.tar.gz",
            "149efa3659ecb9b656f49ed1c3f6527e5d069730a0f7f54e072afa8f2377ae04",
            "9a73a05033c76ccec9dba2285eabdd897d347186908fa79417356f915fdb9427"),
    "victoria-metrics-prod":("VictoriaMetrics/VictoriaMetrics","1.159.0","victoria-metrics-linux-{arch}-v1.159.0.tar.gz",
            "84399116f791ab473fb3d9cf0185e8d6cd6f0d2a6cac4f4a251a4613fa04c67d",
            "0c618112363f0e9e98969f344e3d8f478a523a8e040eb87c386d9d722806127f"),
    "otelcol":("open-telemetry/opentelemetry-collector-releases","0.167.0","otelcol_0.167.0_linux_{arch}.tar.gz",
            "03c2c318ad6fce769098ad860c860c30a2a8069b9881e158f2c78daaacbdcf89",
            "e8a6ff7207221f7db70772c3eb9fdacee8d90153c8809fb34cfc2bf3037b02b2"),
}

MODULES={
    "prometheus":("v0.317.0","h1:UAookqhtgQdVoqOO7/wb3a5Cat/ddeESV1TNSgoEEA4="),
    "compliance":("v0.0.0-20261218081216-1f3b4785fcf6","h1:yORzzAW9iqCjA0PpCe+Rh7UXgjEBRk3VkhhV+vaBI58=")
}

def checksum(path):
    with path.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()

def binary(name,base,arch):
    repo,version,artifact,arm,x86=TOOLS[name]
    filename=artifact.format(arch=arch,zero_arch="x64" if arch=="amd64" else arch)
    expected=arm if arch=="arm64" else x86
    url=f"https://github.com/{repo}/releases/download/v{version}/{filename}"
    src=base/"downloads"/filename
    if not src.exists():
        with tempfile.TemporaryDirectory(dir=src.parent) as tmp:
            file=Path(tmp)/filename
            subprocess.run(["curl","-fLsS","--retry","3","--connect-timeout","15",url,"-o",file],check=True)
            if checksum(file)!=expected:raise ValueError("unexpected digest for "+filename)
            file.replace(src)
    if checksum(src)!=expected:raise ValueError("unexpected digest for "+str(src))
    def install(handle,dest):
        with tempfile.TemporaryDirectory(dir=base/"bin") as tmp:
            temp=Path(tmp)/dest
            with temp.open("wb") as out:shutil.copyfileobj(handle,out)
            temp.chmod(0o755)
            target=base/"bin"/dest
            if not target.is_file() or checksum(target)!=checksum(temp):temp.replace(target)
    if name=="zero":
        with src.open("rb") as f:install(f,name)
    else:
        want={name,"promtool"} if name=="prometheus" else {name}
        with tarfile.open(src,"r|gz") as tar:
            for item in tar:
                dest=Path(item.name).name
                if dest in want and item.isfile():
                    with tar.extractfile(item) as f:install(f,dest)
                    want.remove(dest)
        if want:raise ValueError(f"missing binaries in {filename}: {want}")
    print(filename,expected,flush=True)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--base",type=Path,default=Path(os.getenv("ZMBASE",Path.home()/".cache/zerometrics")))
    ap.add_argument("--tests",action="store_true",help="install Prometheus, VM, Collector, and Python test dependencies")
    ap.add_argument("--cluster",action="store_true",help="install the cluster test tools without the comparison database")
    a=ap.parse_args()
    machine=os.uname()
    if "orbstack" not in machine.release.lower():sys.exit("Run inside the OrbStack Linux machine")
    arch={"aarch64":"arm64","x86_64":"amd64"}[machine.machine]
    base=a.base.resolve()
    for sub in ("downloads","bin","sources","reports"):
        (base/sub).mkdir(parents=True,exist_ok=True)
    for name in TOOLS if a.tests or a.cluster else ("zero",):
        if a.cluster and name=="victoria-metrics-prod":continue
        binary(name,base,arch)
    if not (a.tests or a.cluster):return
    for name,(version,expected) in MODULES.items():
        mod="github.com/prometheus/"+name+"@"+version
        data=json.loads(subprocess.check_output(["go","mod","download","-json",mod],cwd=base))
        if data.get("Sum")!=expected:raise ValueError("unexpected module digest for "+mod)
        link=base/"sources"/name
        if not link.exists():link.symlink_to(data["Dir"],target_is_directory=True)
        if link.resolve()!=Path(data["Dir"]).resolve():raise ValueError("incorrect source link: "+str(link))
        print(mod,expected,flush=True)
    if not (base/"py/bin/python").is_file():
        subprocess.run([sys.executable,"-m","venv",base/"py"],check=True)
    subprocess.run([base/"py/bin/python","-m","pip","install","--disable-pip-version-check","-r","tests/requirements.txt"],check=True)

if __name__=="__main__":main()
