#!/bin/bash
set -eu
source "$(dirname "$0")/overlay.sh" "$1" promql/zm_compliance_test.go compliance_test.go
export ZEROMETRICS_BINARY=$(realpath "$2")
export PROMETHEUS_COMPLIANCE_PROMQL_BINARY=$(command -v prometheus)
"$PROMETHEUS_COMPLIANCE_PROMQL_BINARY" --version | grep -q 'version 3.17.0 '
if [[ -z ${ZM_COMPLIANCE_DEPLOYMENT:-} ]]; then
    export ZM_COMPLIANCE_CONFIG="$scratch/standalone.json"
    ZM_COMPLIANCE_BEARER=$(PYTHONPATH="$(dirname "$0")/.." python3 -c 'import sys,tenancy; tenancy.local(sys.argv[1]); print(tenancy.bearer())' "$scratch")
    export ZM_COMPLIANCE_BEARER
fi
cd "$source_dir"
log="$scratch/compliance.log"
set +e
go test -mod=readonly -overlay="$overlay" -count=1 -parallel=4 -timeout 5m -v -run '^TestZeroMetrics$' ./promql | tee "$log"
status=${PIPESTATUS[0]}
set -e
if [[ $status -ne 0 ]]; then
    exit "$status"
fi
awk '
    $1 == "---" && $2 == "SKIP:" { skipped++ }
    $1 == "---" && $2 == "PASS:" && $3 ~ /^TestZeroMetrics\/zerometrics\// {
        if ($3 == "TestZeroMetrics/zerometrics/_setup") setup++
        else queries++
    }
    END {
        printf "Verified compliance: setup=%d queries=%d skipped=%d\n", setup+0, queries+0, skipped+0
        if (setup != 1 || queries != 660 || skipped != 0) exit 1
    }
' "$log"
