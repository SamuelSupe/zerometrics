#!/usr/bin/env bash
set -euo pipefail
grep -qi orbstack /proc/sys/kernel/osrelease || { echo "Run inside OrbStack" >&2; exit 1; }
binary=$(realpath "$1")
run_case() {
    local name=$1
    shift
    echo "== $name $* =="
    "$ZMBASE/py/bin/python" -u "tests/cluster/$name.py" --binary "$binary" "$@"
}
run_case cluster --shards 64
run_case protocols
ZM_COMPAT_WRITE_MODE=async run_case protocols
run_case metadata
run_case limits
run_case shared_nothing
run_case read_quorum
run_case checkpoint
run_case ledger
run_case indexed --shards 4
run_case defaults
run_case publication
run_case availability
run_case handoff
for mode in all quorum fast async; do
    run_case generations --mode "$mode"
    if [[ $mode != all ]]; then run_case availability --only online --mode "$mode"; fi
done
run_case placement
run_case balancing
run_case disaster
run_case tiers
run_case rollup_repair
run_case clock
run_case windows
