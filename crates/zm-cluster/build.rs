use std::env;

fn main() {
    println!("cargo:rerun-if-changed=../../proto/cluster/v1/cluster.proto");
    println!("cargo:rerun-if-env-changed=PROTOC");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-check-cfg=cfg(zero_native)");
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    if cfg!(feature = "zerolang")
        && env::var("CARGO_CFG_TARGET_OS").unwrap() == "linux"
        && matches!(arch.as_str(), "aarch64" | "x86_64")
    {
        println!("cargo:rustc-cfg=zero_native");
    }
    tonic_prost_build::configure()
        .bytes(".")
        .compile_protos(&["../../proto/cluster/v1/cluster.proto"], &["../../proto"])
        .expect("compile the cluster protocol with protoc");
}
