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
go test -mod=readonly -overlay="$overlay" -count=1 -parallel=4 -timeout 5m -v -run '^TestZeroMetrics$' ./promql
