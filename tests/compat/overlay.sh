#!/bin/bash
# Go rejects an overlay inside GOMODCACHE. Keep the verified module cache
# read-only, and use a disposable clone as the overlay target.
set -eu
export GOWORK=off
grep -qi orbstack /proc/sys/kernel/osrelease || { echo "Run in OrbStack" >&2; exit 1; }
scratch=$(mktemp -d)
trap 'chmod -R u+w "$scratch"; rm -rf "$scratch"' EXIT
source_dir=$scratch/source
overlay=$scratch/overlay.json
cp -r --reflink=auto "$(realpath "$1")" "$source_dir"
python3 - "$source_dir" "$2" "$(dirname "${BASH_SOURCE[0]}")/$3" "$overlay" <<'PY'
import json,sys,pathlib
repo,target,local,path=map(pathlib.Path,sys.argv[1:])
path.write_text(json.dumps({"Replace":{str(repo/target):str(local.resolve())}}))
PY
