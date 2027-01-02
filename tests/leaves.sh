#!/bin/bash
set -eu
grep -qi orbstack /proc/sys/kernel/osrelease || { echo 'Run in OrbStack' >&2; exit 1; }
cd "$(dirname "$0")/.."
project=$PWD
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
for arch in aarch64 x86_64; do
    names=(first_stale variation integer_check affine expand keydiff head_run replica_gather indexed_expand query_gather)
    names+=(fresh wal_gather column_gather float_flags minimum maximum sum_exact pack pack_wide unpack unpack_values)
    names+=(ascii inversions value_inversions bucket_check accumulate events packed_flags packed_reduce packed_bins)
    names+=(zip_times vote rw_samples intervals route intersect)
    names+=(rendezvous timestamp_dedup replica_compare interval_coverage histogram_merge block_diff archive_filter)
    names+=(kahan_sum linear_regression hist_decreased rw_v2_samples bucket_deltas xor_delta_decode ts_delta_encode json_safe)
    names+=(welford_var4 point24_extrema point24_clamp point24_div_scalar hist_scale)
    names+=(ts_delta_decode sample_ts_delta)
    names+=(ascii_scan postings_diff postings_union)
    names+=(transpose_u32 untranspose_u32 transpose_u64 untranspose_u64 find_delim4 parse_u64_digits)
    names+=(scaled_dod_check scaled_dod_reconstruct dense_extrema dense_binop_f64 dense_welford hist_combine_kahan)
    for name in "${names[@]}"; do
        args=()
        case "$arch/$name" in
            aarch64/*) profile=zerolang-neon-arm64-v1 ;;
            x86_64/first_stale|x86_64/variation|x86_64/integer_check|x86_64/float_flags|x86_64/fresh|\
            x86_64/inversions|x86_64/value_inversions|x86_64/bucket_check) profile=zerolang-leaf-v1 ;;
            *) profile=zerolang-simd-v1 ;;
        esac
        if [ -f "kernels/$name.$arch.json" ]; then args=(--contract "kernels/$name.$arch.json");fi
        file=kernels/$name.$arch.hex
        zero verify-leaf --file "$file" --profile "$profile" --target "linux-$arch" "${args[@]}" --compact
        zero lint --target "linux-$arch" --file "$file" --compact
        zero pack --file "$file" --out "$dir/$name.bin" --compact
    done
    (
        cd "$dir"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/leaves.c" -o "verify-$arch"
        "./verify-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/runs.c" -o "verify-runs-$arch"
        "./verify-runs-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/replicas.c" -o "verify-replicas-$arch"
        "./verify-replicas-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/leaves_v6.c" -lm -o "verify-v6-$arch"
        "./verify-v6-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/leaves_v7_promql.c" -lm -o "verify-v7-promql-$arch"
        "./verify-v7-promql-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static -I"$project/tests" "$project/tests/leaves_v7_codec.c" -lm -o "verify-v7-codec-$arch"
        "./verify-v7-codec-$arch"
        "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static "$project/tests/leaves_v7_index.c" -o "verify-v7-index-$arch"
        "./verify-v7-index-$arch"
        for v8 in miniblock agent scaled_dod promql_dense hist_combine; do
            "$arch-linux-gnu-gcc" -Wall -Werror -O2 -static -I"$project/tests" "$project/tests/leaves_v8_$v8.c" -lm -o "verify-v8-$v8-$arch"
            "./verify-v8-$v8-$arch"
        done
    )
done
