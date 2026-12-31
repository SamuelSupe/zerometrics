#!/usr/bin/env python3
"""Bundle reproducible benchmark evidence without including the live database."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tarfile
import tempfile

from report import summarize

PREFIXES = (
    (os.environ.get("ZMBASE"), "$ZMBASE"),
    (str(Path(__file__).resolve().parents[1]), "$PROJECT"),
    (str(Path.home()), "$HOME"),
)

TRIAL_FILES = (
    "acked.bin", "uncertain.bin", "commands.json", "client-command.json",
    "server.log", "client.log", "samples.jsonl", "drain.jsonl", "device.jsonl",
    "load.json", "config.yaml", "seed.json", "initial.json", "audit.json",
    "recovery.json",
)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def normalize(text):
    # Logs are from the synthetic generator. Keep error diagnostics, binaries'
    # fingerprints and file basenames while removing machine-specific prefixes.
    for prefix, variable in PREFIXES:
        if prefix:
            text = text.replace(prefix, variable)
    return re.sub(r"(/scon/containers/)[A-Za-z0-9]+", r"\1$CONTAINER", text)


def include(source, dest):
    if not source.is_file() or source.is_symlink():
        raise ValueError(f"expected a regular file: {source}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        raise ValueError(f"duplicate entry: {dest}")
    if source.suffix in (".json", ".jsonl", ".yaml", ".log", ".txt", ".md", ".csv"):
        with source.open(encoding="utf-8") as src, dest.open("x", encoding="utf-8") as out:
            for line in src:
                out.write(normalize(line))
    else:
        shutil.copyfile(source, dest)


def export(trials, extra, archive):
    archive.parent.mkdir(parents=True, exist_ok=True)
    if archive.exists():
        raise FileExistsError(archive)
    with tempfile.TemporaryDirectory(prefix="zm-evidence-") as tmp:
        root = Path(tmp)/"evidence"
        summary = []
        for trial in trials:
            staged = root/"runs"/trial.name
            for directory in ("", "resumed"):
                for name in TRIAL_FILES:
                    source = trial/directory/name
                    if source.exists():
                        include(source, staged/directory/name)
            # Re-evaluate the copied evidence, including failed and incomplete
            # trials, so the bundle works without the original paths.
            result = summarize(staged)
            summary.append(result)
            print(trial.name, result["status"], flush=True)
        for source in extra:
            include(source, root/"checks"/source.name)
        (root/"trials.json").write_text(json.dumps(summary, indent=2)+"\n")
        with (root/"SHA256SUMS").open("w") as out:
            for f in sorted(root.rglob("*")):
                if f.is_file() and f.name!="SHA256SUMS":
                    print(digest(f)+"  "+str(f.relative_to(root)), file=out)
        with tarfile.open(archive, "x:gz", compresslevel=4) as bundle:
            bundle.add(root, arcname=root.name)
    sha = digest(archive)
    archive.with_name(archive.name+".sha256").write_text(sha+"  "+archive.name+"\n")
    print(sha, archive)


if __name__=="__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("trials", type=Path, nargs="+")
    ap.add_argument("--include", type=Path, action="append", default=[])
    ap.add_argument("--output", type=Path, required=True)
    args=ap.parse_args()
    if "orbstack" not in os.uname().release.lower():
        ap.error("run in OrbStack")
    export(args.trials, args.include, args.output)
