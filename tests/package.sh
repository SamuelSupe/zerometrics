#!/bin/bash
# Verify the actual distributable without reusing the build directory.
set -euo pipefail
grep -qi orbstack /proc/sys/kernel/osrelease || { echo 'Run in OrbStack' >&2; exit 1; }
folder=$(dirname "$(realpath "$1")")
file=$(basename "$1")
project=$(realpath "$(dirname "$0")/..")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$folder"
sha256sum --check "$file.sha256"
tar xzf "$file" -C "$work"
cd "$work/${file%.tar.gz}"
sha256sum --check --quiet SHA256SUMS
python3 - <<'PY'
from pathlib import Path
import hashlib,json,re
from urllib.parse import unquote
with open("zerometrics","rb") as f:
    assert hashlib.file_digest(f,"sha256").hexdigest()==json.load(open("BUILD.json"))["sha256"]
with open("zmmigrate","rb") as f:
    assert hashlib.file_digest(f,"sha256").hexdigest()==json.load(open("BUILD.json"))["zmmigrate_sha256"]
assert Path("third-party/go/github.com/prometheus/prometheus@v0.317.0/LICENSE").is_file()
assert Path("kernels/intent.md").is_file()
for page in [Path("README.md"), *Path("docs").rglob("*.md")]:
    for link in re.findall(r"\]\(([^)\s]+)\)", page.read_text()):
        path = unquote(link.split("#", 1)[0])
        if path and "://" not in path and not path.startswith("mailto:"):
            assert (page.parent/path).is_file(), (page, path)
print("verified",len(Path("SHA256SUMS").read_text().splitlines()),"packaged files")
PY
binary=$PWD/zerometrics
if [[ "$file" == *linux-x86_64.tar.gz && "$(uname -m)" == aarch64 ]]; then
    cat > "$work/runner" <<'SH'
#!/bin/bash
exec /usr/x86_64-linux-gnu/lib/ld-linux-x86-64.so.2 --library-path /usr/x86_64-linux-gnu/lib "$ZM_PACKAGED_EXE" "$@"
SH
    chmod 755 "$work/runner"
    export ZM_PACKAGED_EXE="$binary"
    binary="$work/runner"
fi
"$binary" --version
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
export ZM_WRITE_TOKEN=$(cat run/local/auth/101.write.token)
"$binary" --check-config --config examples/standalone.yaml
"$binary" --check-config --config examples/tiers.yaml
"$binary" --check-config --config examples/grafana/standalone.yaml
"$binary" --check-config --config examples/object-storage.yaml
py="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
for profile in cluster cluster-indexed cluster-tiered cluster-async; do
    run="run/v05/$profile"
    mkdir -p "$run"
    bash scripts/cluster-dev-certs.sh "$run/identity" store-a store-b store-c store-d store-e store-f \
        insert-a insert-b select-a select-b admin-a repair-a backup-a 2>"$work/$profile-certs.log"
    "$py" scripts/tenant_dev.py --cluster --dir "$run/auth" --init
    "$binary" --role zm-admin --operation keygen --signing-key "$run/signing.der" \
        --config-public-key "$run/deployment.pub"
    "$binary" --role zm-admin --operation sign --config "examples/$profile.yaml" \
        --signing-key "$run/signing.der" --output "$run/deployment.yaml"
    for pair in storage:store-a insert:insert-a select:select-a repair:repair-a admin:admin-a backup:backup-a; do
        "$binary" --check-config --role "zm-${pair%:*}" --node-id "${pair#*:}" --config "$run/deployment.yaml"
    done
done
python3 scripts/cluster_upgrade.py --help > /dev/null
./zmmigrate export -help > /dev/null 2>&1
promtool check config examples/prometheus.yaml
otelcol validate --config=examples/collector.yaml
python3 "$project/tests/e2e.py" --binary "$binary"
python3 "$project/tests/columns.py" --binary "$binary"
python3 "$project/tests/batch.py" --binary "$binary"
PYTHONPATH="$project/tests" python3 - "$binary" <<'PY'
import sys
from crash import replay_scrapes
print(replay_scrapes(sys.argv[1]))
PY
"${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python" "$project/tests/otlp.py" --binary "$binary"
