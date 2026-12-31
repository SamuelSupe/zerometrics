#!/bin/bash
set -eu
export ZM_CORPUS=$(realpath -m "$2")
source "$(dirname "$0")/overlay.sh" "$1" promql/promqltest/zm_export_test.go export_test.go
cd "$source_dir"
grep -q '^3.17.0$' VERSION || { echo "Require Prometheus 3.17.0 source" >&2; exit 1; }
go test -mod=readonly -overlay="$overlay" -count=1 -run '^TestExportZeroMetricsCorpus$' ./promql/promqltest
