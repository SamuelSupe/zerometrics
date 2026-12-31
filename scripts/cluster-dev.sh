#!/usr/bin/env bash
# Isolated loopback rehearsal. No implicit creation, reset or data deletion.
set -euo pipefail
grep -qi orbstack /proc/sys/kernel/osrelease || { echo "Run inside OrbStack Linux" >&2; exit 1; }
cd "$(dirname "$0")/.."
profile=cluster
peers=(store-a store-b store-c store-d)
bin=./zerometrics
if [[ ! -x $bin ]]; then
    bin="$HOME/.cache/zerometrics/target/release/zerometrics"
    if [[ -n "${ZMBASE:-}" ]]; then bin="$ZMBASE/target/release/zerometrics"; fi
    if [[ -n "${CARGO_TARGET_DIR:-}" ]]; then bin="$CARGO_TARGET_DIR/release/zerometrics"; fi
fi
if [[ -n "${ZM_BIN:-}" ]]; then bin="$ZM_BIN"; fi
[[ -x $bin ]] || { echo "Build the binary or set ZM_BIN." >&2; exit 1; }
first=()
check=false
for flag in "$@"; do
    case "$flag" in
        --bootstrap) first=(--bootstrap) ;;
        --smoke) check=true ;;
        --indexed|--tiered|--async)
            [[ $profile == cluster ]] || { echo "Select one cluster profile." >&2; exit 2; }
            profile="cluster-${flag#--}" ;;
        *) echo "Usage: bash scripts/cluster-dev.sh [--indexed|--tiered|--async] [--bootstrap] [--smoke]" >&2; exit 2 ;;
    esac
done
if (( $# > 3 )); then exit 2; fi
root=run/v05/$profile
template=examples/$profile.yaml
cfg="$root/deployment.yaml"
# All examples use the same local ports, but never share data or identities.
mkdir -p run/v05
exec 8>run/cluster-dev.lock
flock -n 8 || { echo "A rehearsal is already running." >&2; exit 1; }
if [[ $profile == cluster-indexed ]]; then
    peers+=(store-e store-f)
    export TOKIO_WORKER_THREADS=4 GOMAXPROCS=4
else
    export TOKIO_WORKER_THREADS=3 GOMAXPROCS=2
fi
if [[ $profile == cluster-async ]]; then peers=(store-a store-b store-c); fi
py=${ZM_PYTHON:-python3}
auth_dir="$root/auth"
if (( ${#first[@]} )); then
    mkdir "$root" || { echo "Existing rehearsal directory. Restart without --bootstrap." >&2; exit 1; }
    bash scripts/cluster-dev-certs.sh "$root/identity" "${peers[@]}" \
        insert-a insert-b select-a select-b admin-a repair-a backup-a 2>"$root/certs.log"
    "$py" scripts/tenant_dev.py --cluster --dir "$auth_dir" --init
    "$bin" --role zm-admin --operation keygen --signing-key "$root/publisher.der" --config-public-key "$root/deployment.pub"
else
    "$py" scripts/tenant_dev.py --cluster --dir "$auth_dir"
    for n in "${peers[@]}"; do
        [[ -f "$root/$n/IDENTITY" ]] || { echo "A complete storage set is required. Use --bootstrap only for a new rehearsal." >&2; exit 1; }
    done
fi
probe=()
if [[ $profile == cluster-tiered || $profile == cluster-async ]]; then
    if (( ${#first[@]} )); then
        "$py" - "$template" "$root" <<'PY'
import json
from pathlib import Path
import sys
template, root = map(Path, sys.argv[1:])
text = template.read_text()
placeholder = "/var/lib/zerometrics/example-objects"
if text.count(placeholder) != 1:
    raise SystemExit("Expected one example object root")
with (root/"input.yaml").open("x") as f:
    f.write(text.replace(placeholder, json.dumps(str((root/"objects").resolve()))))
PY
    fi
    template="$root/input.yaml"
    probe+=(--tiered)
    if [[ $profile == cluster-async ]]; then probe+=(--async); fi
fi
if (( ${#first[@]} )); then
    "$bin" --role zm-admin --operation sign --config "$template" --output "$cfg" \
        --signing-key "$root/publisher.der" --config-public-key "$root/deployment.pub"
fi
"$py" scripts/tenant_dev.py --cluster --dir "$auth_dir" --tenant 202
"$bin" --role zm-admin --node-id admin-a --config "$cfg" --check-config
stores=()
clients=()
cleanup() {
    trap - EXIT TERM INT
    for p in "${clients[@]}"; do kill -TERM "$p" 2>/dev/null || :; done
    for p in "${clients[@]}"; do wait "$p" || :; done
    for p in "${stores[@]}"; do kill -TERM "$p" 2>/dev/null || :; done
    for p in "${stores[@]}"; do wait "$p" || :; done
}
trap cleanup EXIT
trap 'exit 0' INT TERM
start() {
    local role=$1 name=$2 http=$3
    shift 3
    "$bin" --config "$cfg" --role "zm-$role" --node-id "$name" --http-addr "127.0.0.1:$http" \
        "$@" >>"$root/$name.log" 2>&1 &
    if [[ $role == storage ]]; then stores+=("$!"); else clients+=("$!"); fi
}
for i in "${!peers[@]}"; do
    start storage "${peers[i]}" "$((9430+i))" "${first[@]}"
done
start insert insert-a 8428 --grpc-addr 127.0.0.1:4317
start insert insert-b 8438 --grpc-addr 127.0.0.1:14317
start select select-a 8429
start select select-b 8439
for ((i=0; i<300; ++i)); do
    for p in "${stores[@]}" "${clients[@]}"; do
        kill -0 "$p" 2>/dev/null || { echo "A role exited. See $root/*.log." >&2; exit 1; }
    done
    ready=true
    for port in 8428 8438 8429 8439; do
        if ! curl --max-time 1 -fs -H "@$auth_dir/101.platform.headers" "http://127.0.0.1:$port/api/v1/status/cluster" | grep '"complete":true' >/dev/null; then
            ready=false
            break
        fi
    done
    if $ready; then break; fi
    sleep .2
done
$ready || { echo "Cluster did not become complete. See $root/*.log." >&2; exit 1; }
"$bin" --config "$cfg" --role zm-repair --node-id repair-a >>"$root/repair-a.log" 2>&1 &
clients+=("$!")
echo "Ready. Write on 8428/8438, OTLP gRPC on 4317/14317, PromQL on 8429/8439."
if $check; then
    "$py" scripts/cluster-probe.py --dir "$auth_dir" "${probe[@]}"
    exit 0
fi
echo "Press Ctrl+C to stop. Volumes remain under $root."
wait -n
echo "A role exited. Stopping the other rehearsal processes." >&2
exit 1
