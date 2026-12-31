#!/usr/bin/env bash
set -euo pipefail
grep -qi orbstack /proc/sys/kernel/osrelease || { echo "Run inside OrbStack" >&2; exit 1; }
binary=$(realpath "$1")
dir="${2:-$ZMBASE/reports/cluster}"
mkdir -p "$dir"
echo "Cluster write mode ${ZM_COMPAT_WRITE_MODE:-quorum}"
bash tests/compat/export.sh "$ZMBASE/sources/prometheus" "$dir/corpus.jsonl"
features_go=$(realpath tests/compat/features.go)
(cd "$ZMBASE/sources/prometheus" && GOWORK=off go run -mod=readonly "$features_go") >"$dir/features.json"
# Each worker uses separate ports, volumes and certificates. Always wait
# for all children, including when one comparison reports a mismatch.
jobs=()
for part in 0 1 2; do
    "$ZMBASE/py/bin/python" -u tests/cluster/corpus.py --binary "$binary" --corpus "$dir/corpus.jsonl" \
        --features "$dir/features.json" --report "$dir/results-$part.jsonl" --part "$part/3" \
        >"$dir/worker-$part.log" 2>&1 &
    jobs+=("$!")
done
failure=0
for p in "${jobs[@]}"; do
    wait "$p" || failure=1
done
for part in 0 1 2; do tail -4 "$dir/worker-$part.log"; done
if ((failure)); then echo "Inspect the worker logs under $dir" >&2; exit 1; fi
cat "$dir"/results-{0,1,2}.jsonl > "$dir/diff.jsonl"
python3 - "$dir/diff.jsonl" <<'PY'
import collections, json, sys
with open(sys.argv[1]) as rows:
    totals = collections.Counter(json.loads(line)["category"] for line in rows)
if totals != {"match": 2559, "matching_error": 418}:
    sys.exit(f"Prometheus 3.17.0 corpus is incomplete or different: {totals}")
print("Verified 2977 results", dict(totals))
PY
for mode in native raw rust; do
    log="$dir/compliance-$mode.log"
    ZM_COMPLIANCE_MODE="$mode" "$ZMBASE/py/bin/python" tests/cluster/compliance.py --binary "$binary" >"$log" 2>&1 ||
        { tail -40 "$log"; exit 1; }
    echo "== $mode =="
    grep 'verified identical scrape inputs' "$log"
    # The upstream runner may skip unsupported PromQL and still exit 0.
    # The pinned suite contains one setup case and 660 expanded queries.
    awk '
        $1 == "---" && $2 == "SKIP:" { skipped++ }
        $1 == "---" && $2 == "PASS:" && $3 ~ /^TestZeroMetrics\/zerometrics\// {
            if ($3 == "TestZeroMetrics/zerometrics/_setup") setup++
            else queries++
        }
        END {
            printf "Verified %d queries, %d skipped\n", queries, skipped
            if (setup != 1 || queries != 660 || skipped) exit 1
        }
    ' "$log" || { echo "Incomplete compliance run, inspect $log" >&2; exit 1; }
    tail -2 "$log"
done
