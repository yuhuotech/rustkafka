use std::env;
use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let specs_dir = manifest_dir.join("../../specs/kafka-3.9");
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let out_file = out_dir.join("generated.rs");

    println!("cargo:rerun-if-changed={}", specs_dir.display());
    println!("cargo:rerun-if-changed=../rk-protocol-gen/src/lib.rs");

    let count = rk_protocol_gen::generate_from_specs_dir(&specs_dir, &out_file)
        .expect("failed to generate Kafka protocol bindings from specs/kafka-3.9");
    assert!(count >= 176, "expected full Kafka 3.9 specs, got {count}");
}
