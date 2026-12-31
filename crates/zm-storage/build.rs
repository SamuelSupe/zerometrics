use std::env;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-check-cfg=cfg(zero_native)");
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    if cfg!(feature = "zerolang")
        && env::var("CARGO_CFG_TARGET_OS").unwrap() == "linux"
        && matches!(arch.as_str(), "aarch64" | "x86_64")
    {
        println!("cargo:rustc-cfg=zero_native");
    }
}
