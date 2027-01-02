use std::{
    env,
    path::{Path, PathBuf},
    process::Command,
};

fn run(cmd: &mut Command) {
    let status = cmd
        .status()
        .unwrap_or_else(|e| panic!("cannot run {cmd:?}: {e}"));
    assert!(status.success(), "failed: {cmd:?}");
}

fn kernel(out: &Path, arch: &str, name: &str, profile: &str) {
    let target = format!("linux-{arch}");
    let file = format!("../../kernels/{name}.{arch}.hex");
    let cli = env::var_os("ZERO").unwrap_or_else(|| "zero".into());
    println!("cargo:rerun-if-changed={file}");
    let mut verify = Command::new(&cli);
    verify.args([
        "verify-leaf",
        "--target",
        &target,
        "--profile",
        profile,
        "--file",
        &file,
        "--compact",
    ]);
    let contract = format!("../../kernels/{name}.{arch}.json");
    if Path::new(&contract).is_file() {
        println!("cargo:rerun-if-changed={contract}");
        verify.args(["--contract", &contract]);
    }
    run(&mut verify);
    run(Command::new(&cli).args(["lint", "--target", &target, "--file", &file, "--compact"]));
    run(Command::new(&cli)
        .args(["pack", "--file", &file, "--out"])
        .arg(out.join(format!("{name}.bin")))
        .arg("--compact"));
}

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    println!("cargo:rerun-if-env-changed=ZERO");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-check-cfg=cfg(zero_native)");
    if cfg!(feature = "zerolang")
        && env::var("CARGO_CFG_TARGET_OS").unwrap() == "linux"
        && matches!(arch.as_str(), "aarch64" | "x86_64")
    {
        let profile = if arch == "aarch64" {
            "zerolang-neon-arm64-v1"
        } else {
            "zerolang-leaf-v1"
        };
        for name in [
            "first_stale",
            "variation",
            "integer_check",
            "float_flags",
            "fresh",
            "inversions",
            "value_inversions",
            "bucket_check",
        ] {
            kernel(&out, &arch, name, profile);
        }
        let simd = if arch == "aarch64" {
            "zerolang-neon-arm64-v1"
        } else {
            "zerolang-simd-v1"
        };
        for name in [
            "affine",
            "zip_times",
            "vote",
            "rw_samples",
            "intervals",
            "rendezvous",
            "replica_compare",
            "timestamp_dedup",
            "interval_coverage",
            "histogram_merge",
            "block_diff",
            "archive_filter",
            "route",
            "intersect",
            "expand",
            "keydiff",
            "pack",
            "pack_wide",
            "unpack",
            "unpack_values",
            "head_run",
            "replica_gather",
            "wal_gather",
            "column_gather",
            "indexed_expand",
            "query_gather",
            "minimum",
            "maximum",
            "sum_exact",
            "ascii",
            "accumulate",
            "events",
            "packed_flags",
            "packed_reduce",
            "packed_bins",
            "kahan_sum",
            "linear_regression",
            "hist_decreased",
            "rw_v2_samples",
            "bucket_deltas",
            "xor_delta_decode",
            "ts_delta_encode",
            "ts_delta_decode",
            "sample_ts_delta",
            "json_safe",
            "welford_var4",
            "point24_extrema",
            "point24_clamp",
            "point24_div_scalar",
            "hist_scale",
            "ascii_scan",
            "postings_diff",
            "postings_union",
            "transpose_u32",
            "untranspose_u32",
            "transpose_u64",
            "untranspose_u64",
            "find_delim4",
            "parse_u64_digits",
            "scaled_dod_check",
            "scaled_dod_reconstruct",
            "dense_extrema",
            "dense_binop_f64",
            "dense_welford",
            "hist_combine_kahan",
        ] {
            kernel(&out, &arch, name, simd);
        }
        println!("cargo:rustc-cfg=zero_native");
    }
}
